use crate::conn::opening::{Opening, Progress};
use crate::{catalogs, conn, database, runtime::local, sys};
use dope_core::executor::boot;
use std::{marker, pin, ptr, task};

pub(crate) enum Open<'local, 'd: 'local, I: catalogs::Catalog> {
    Input {
        local: pin::Pin<&'local local::State<'d, I>>,
        report: &'local mut crate::open::Completion,
    },
    Active(
        crate::Installed<'local, 'd, I, true>,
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

impl<'local, 'd: 'local, I: catalogs::Catalog> boot::Root<'d> for Open<'local, 'd, I> {
    type Output = Result<crate::Installed<'local, 'd, I>, crate::open::Error>;

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let (budget, clock) = context.into_poll();
        let now = clock.now();
        let source = match &self {
            Self::Input { local, .. } => local.get_ref(),
            Self::Active(owner, ..) => owner.source,
        };
        let work = &source.work;
        let config = &source.settings.config;
        let local;
        let scope;
        let (owner, db, mut phase) = match self {
            Self::Input { report, .. } => {
                let report = match report.admit() {
                    Ok(report) => report,
                    Err(error) => return boot::Poll::Ready(Err(error)),
                };
                let target = match source.database.take() {
                    Some(target) => target,
                    None => return boot::Poll::Ready(Err(crate::open::Error::AlreadyStarted)),
                };
                // SAFETY: successful Target consumption grants the sole native installation.
                local = unsafe { &mut *source.execution.get() };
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
                        local.retry.finish();
                        work.health.complete(&mut report.errors);
                        return boot::Poll::Ready(Err(crate::open::Error::Step(error)));
                    }
                };
                if let Err(error) = work.admit(config.work.open.progress) {
                    drop(db);
                    local.retry.finish();
                    work.health.complete(&mut report.errors);
                    return boot::Poll::Ready(Err(error.into()));
                }
                conn::ffi::progress(work, &db);
                // SAFETY: the same consumed admission owns this vacant connection field.
                let db = ptr::NonNull::from(unsafe { &mut *source.connection.as_ptr() }.insert(db));
                let owner = crate::Installed {
                    source,
                    report,
                    pinned: marker::PhantomPinned,
                };
                (
                    owner,
                    db,
                    Phase::Configure(Opening::new(storage, options), commands),
                )
            }
            Self::Active(owner, db, mut phase) => {
                // SAFETY: this sole admitted owner has not published any client.
                local = unsafe { &mut *source.execution.get() };
                if !matches!(phase, Phase::Failing(_)) {
                    match local.retry.poll(now, budget.target().into()) {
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
        let local::Execution {
            statements: slots,
            retry,
        } = local;
        let phase = 'turn: loop {
            'advanced: {
                let failure = match phase {
                    Phase::Configure(mut opening, commands) => {
                        let result = opening.advance(native, source);
                        if let Ok(Progress::Ready) = result {
                            conn::ffi::authorizer(work, native);
                            phase = Phase::Commands(commands);
                            break 'advanced;
                        }
                        phase = Phase::Configure(opening, commands);
                        match result {
                            Ok(_) => break 'advanced,
                            Err(failure) => failure,
                        }
                    }
                    Phase::Commands(ref mut commands) => {
                        let Some((sql, tail)) = commands.split_first() else {
                            native.limit(
                                libsqlite3_sys::SQLITE_LIMIT_VARIABLE_NUMBER,
                                config.param_limit(),
                            );
                            phase = Phase::Prepare(0);
                            break 'advanced;
                        };
                        match native.execute(work, sql) {
                            Ok(()) => {
                                *commands = tail;
                                break 'advanced;
                            }
                            Err(failure) => failure,
                        }
                    }
                    Phase::Prepare(ref mut used) => {
                        match slots.prepare(native, work, config, used) {
                            Ok(true) => {
                                work.finish(retry);
                                return boot::Poll::Ready(Ok(conn::ffi::ready(owner)));
                            }
                            Ok(false) => break 'advanced,
                            Err(failure) => failure,
                        }
                    }
                    Phase::Failing(error) => {
                        if let Some(last) = slots.last()
                            && last.retire(work) != 0
                        {
                            phase = Phase::Failing(error);
                            break 'advanced;
                        }
                        return boot::Poll::Ready(Err(crate::open::Error::Step(error)));
                    }
                };
                let error = match failure {
                    sys::Failure::Native(fault) if fault.is_busy() => {
                        let wake = budget.target().into();
                        if work.meter.has_budget() {
                            match retry.defer(&config.work.open.contention, now, fault, wake) {
                                task::Poll::Pending => break 'turn phase,
                                task::Poll::Ready(Ok(())) => break 'advanced,
                                task::Poll::Ready(Err(error)) => error,
                            }
                        } else {
                            fault.busy()
                        }
                    }
                    error => error.finish(),
                };
                if matches!(phase, Phase::Prepare(_)) {
                    phase = Phase::Failing(error);
                    continue 'turn;
                }
                return boot::Poll::Ready(Err(crate::open::Error::Step(error)));
            }
            if budget.try_continue().is_none() {
                break phase;
            }
        };
        drop(scope);
        boot::Poll::Pending(Self::Active(owner, db, phase))
    }
}
