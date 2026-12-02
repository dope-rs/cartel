use crate::api::{stmt, work::Work};
use crate::{catalogs, conn, database, retry, runtime, sys};
use dope_core::driver::schedule::{clock, ready::wake};
use dope_core::executor::boot;
use std::{marker, pin, ptr, task};

mod opening;
use opening::{Opening, Progress};
use runtime::local;

pub(crate) enum Open<'local, 'd: 'local, I: catalogs::Catalog> {
    Input(
        pin::Pin<&'local local::State<'d, I>>,
        &'local mut crate::open::Completion,
    ),
    Active(
        conn::Installed<'local, 'd, I, true>,
        ptr::NonNull<sys::Connection>,
        Phase<'d>,
    ),
}

pub(crate) enum Phase<'d> {
    Configure(Opening, sys::Commands<'d>),
    Commands(sys::Commands<'d>),
    Prepare(usize),
    Failing(crate::Error),
}

impl<'local, 'd: 'local, I: catalogs::Catalog> Open<'local, 'd, I> {
    pub(crate) fn new(
        local: pin::Pin<&'local local::State<'d, I>>,
        report: &'local mut crate::open::Completion,
    ) -> Self {
        Self::Input(local, report)
    }
}

impl<'local, 'd: 'local, I: catalogs::Catalog> boot::Root<'d> for Open<'local, 'd, I> {
    type Output = Result<conn::Installed<'local, 'd, I>, crate::open::Error>;

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let (budget, clock) = context.into_poll();
        let now = clock.now();
        let source = match &self {
            Self::Input(local, _) => ptr::NonNull::from(local.get_ref()),
            Self::Active(owner, ..) => owner.source,
        };
        let raw = source.as_ptr();
        // SAFETY: these shared fields remain separate from every native projection.
        let (work, config) = unsafe { (&(*raw).work, &(*raw).config) };
        let retry;
        let statements;
        let scope;
        let (owner, db, mut phase) = match self {
            Self::Input(_, report) => {
                let report = match report.admit() {
                    Ok(report) => report,
                    Err(error) => return boot::Poll::Ready(Err(error)),
                };
                let target = match unsafe { &(*raw).database }.take() {
                    Some(target) => target,
                    None => return boot::Poll::Ready(Err(crate::open::Error::AlreadyStarted)),
                };
                // SAFETY: successful Target consumption grants the sole native installation.
                (retry, statements) = unsafe {
                    (
                        &mut *(*raw).retry.get(),
                        &mut (*(*raw).local.get()).statements,
                    )
                };
                scope = work.heap.enter();
                let (location, options, commands) = target.into_parts();
                let storage = location.kind();
                let opened = match &location {
                    database::Location::File(path) => {
                        sys::Connection::open(&path.0, options.flags())
                    }
                    database::Location::Memory => sys::Connection::open(
                        c":memory:",
                        libsqlite3_sys::SQLITE_OPEN_READWRITE | libsqlite3_sys::SQLITE_OPEN_CREATE,
                    ),
                };
                let db = match opened {
                    Ok(db) => db,
                    Err(error) => {
                        retry.finish();
                        work.health.complete(&mut report.errors);
                        return boot::Poll::Ready(Err(crate::open::Error::Step(error)));
                    }
                };
                if let Err(error) = work.admit(config.work.open.progress) {
                    drop(db);
                    retry.finish();
                    work.health.complete(&mut report.errors);
                    return boot::Poll::Ready(Err(error.into()));
                }
                work.progress(&db, crate::config::Budget::PROGRESS_INTERVAL);
                // SAFETY: the same consumed admission owns this vacant connection field.
                let db =
                    ptr::NonNull::from(unsafe { &mut (*(*raw).local.get()).connection }.insert(db));
                let owner = conn::Installed {
                    source,
                    report,
                    ownership: marker::PhantomData,
                };
                (
                    owner,
                    db,
                    Phase::Configure(Opening::new(storage, options), commands),
                )
            }
            Self::Active(owner, db, mut phase) => {
                // SAFETY: this sole admitted owner has not published any client.
                (retry, statements) = unsafe {
                    (
                        &mut *(*raw).retry.get(),
                        &mut (*(*raw).local.get()).statements,
                    )
                };
                if !matches!(phase, Phase::Failing(_)) {
                    match retry.poll(now, budget.target().into()) {
                        task::Poll::Pending => {
                            return boot::Poll::Pending(Self::Active(owner, db, phase));
                        }
                        task::Poll::Ready(Ok(())) => {}
                        task::Poll::Ready(Err(error)) => match phase {
                            Phase::Configure(..) | Phase::Commands(_) => {
                                return boot::Poll::Ready(Err(crate::open::Error::Step(error)));
                            }
                            _ => phase = Phase::Failing(error),
                        },
                    }
                }
                scope = work.heap.enter();
                (owner, db, phase)
            }
        };
        // SAFETY: the native object remains in the original State through owner reclamation.
        let native = unsafe { db.as_ref() };
        loop {
            phase = match phase {
                Phase::Configure(mut opening, commands) => {
                    match opening.configure_next(native, source) {
                        Ok(Progress::Pending) => Phase::Configure(opening, commands),
                        Ok(Progress::Ready) => {
                            work.authorizer(native);
                            Phase::Commands(commands)
                        }
                        Err(sys::Failure::Native(fault)) if fault.is_busy() => {
                            match defer(retry, work, config, fault, now, budget.target().into()) {
                                task::Poll::Ready(Ok(())) => Phase::Configure(opening, commands),
                                task::Poll::Pending => {
                                    drop(scope);
                                    return boot::Poll::Pending(Self::Active(
                                        owner,
                                        db,
                                        Phase::Configure(opening, commands),
                                    ));
                                }
                                task::Poll::Ready(Err(error)) => {
                                    return boot::Poll::Ready(Err(crate::open::Error::Step(error)));
                                }
                            }
                        }
                        Err(error) => {
                            return boot::Poll::Ready(Err(crate::open::Error::Step(
                                error.finish(),
                            )));
                        }
                    }
                }
                Phase::Commands(commands) => match commands.split_first() {
                    None => {
                        native.limit(
                            libsqlite3_sys::SQLITE_LIMIT_VARIABLE_NUMBER,
                            config.param_limit(),
                        );
                        Phase::Prepare(0)
                    }
                    Some((sql, tail)) => match native.execute(work, sql) {
                        Ok(()) => Phase::Commands(tail),
                        Err(sys::Failure::Native(fault)) if fault.is_busy() => {
                            match defer(retry, work, config, fault, now, budget.target().into()) {
                                task::Poll::Ready(Ok(())) => Phase::Commands(commands),
                                task::Poll::Pending => {
                                    drop(scope);
                                    return boot::Poll::Pending(Self::Active(
                                        owner,
                                        db,
                                        Phase::Commands(commands),
                                    ));
                                }
                                task::Poll::Ready(Err(error)) => {
                                    return boot::Poll::Ready(Err(crate::open::Error::Step(error)));
                                }
                            }
                        }
                        Err(error) => {
                            return boot::Poll::Ready(Err(crate::open::Error::Step(
                                error.finish(),
                            )));
                        }
                    },
                },
                Phase::Prepare(mut used) => {
                    match statements.prepare(native, work, config.stmt_bytes(), &mut used) {
                        Ok(true) => return boot::Poll::Ready(Ok(owner.ready())),
                        Ok(false) => Phase::Prepare(used),
                        Err(sys::Failure::Native(fault)) if fault.is_busy() => {
                            match defer(retry, work, config, fault, now, budget.target().into()) {
                                task::Poll::Ready(Ok(())) => Phase::Prepare(used),
                                task::Poll::Pending => {
                                    drop(scope);
                                    return boot::Poll::Pending(Self::Active(
                                        owner,
                                        db,
                                        Phase::Prepare(used),
                                    ));
                                }
                                task::Poll::Ready(Err(error)) => {
                                    phase = Phase::Failing(error);
                                    continue;
                                }
                            }
                        }
                        Err(error) => {
                            phase = Phase::Failing(error.finish());
                            continue;
                        }
                    }
                }
                Phase::Failing(error) => match statements.retire_one(work) {
                    stmt::Inventory::Empty => {
                        return boot::Poll::Ready(Err(crate::open::Error::Step(error)));
                    }
                    stmt::Inventory::Populated => Phase::Failing(error),
                },
            };
            if budget.try_continue().is_none() {
                drop(scope);
                return boot::Poll::Pending(Self::Active(owner, db, phase));
            }
        }
    }

    fn cancel(self) {
        drop(self);
    }
}

fn defer<'d>(
    retry: &mut retry::Slot<'d>,
    work: &Work,
    config: &crate::config::Config,
    fault: sys::Fault,
    now: clock::Moment<'d>,
    wake: wake::Waker<'d>,
) -> task::Poll<Result<(), crate::Error>> {
    if work.available() {
        retry.defer(&config.work.open.contention, now, fault, wake)
    } else {
        task::Poll::Ready(Err(fault.busy()))
    }
}
