use crate::api::{stmt, work::Work};
use crate::{catalogs, conn, database, options, retry, runtime, sys};
use dope_core::driver::schedule::{clock, ready::wake};
use dope_core::executor::boot;
use std::{marker, pin, ptr, task};

use runtime::local;

pub(crate) enum Open<'local, 'd: 'local, I: catalogs::Catalog> {
    Input {
        local: pin::Pin<&'local local::State<'d, I>>,
        report: &'local mut crate::open::Completion,
    },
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

impl<'local, 'd: 'local, I: catalogs::Catalog> boot::Root<'d> for Open<'local, 'd, I> {
    type Output = Result<conn::Installed<'local, 'd, I>, crate::open::Error>;

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let (budget, clock) = context.into_poll();
        let now = clock.now();
        let source = match &self {
            Self::Input { local, .. } => ptr::NonNull::from(local.get_ref()),
            Self::Active(owner, ..) => owner.source,
        };
        let raw = source.as_ptr();
        // SAFETY: these shared fields remain separate from every native projection.
        let (work, config) = unsafe { (&(*raw).work, &(*raw).settings.config) };
        let retry;
        let stmts;
        let scope;
        let (owner, db, mut phase) = match self {
            Self::Input { report, .. } => {
                let report = match report.admit() {
                    Ok(report) => report,
                    Err(error) => return boot::Poll::Ready(Err(error)),
                };
                let target = match unsafe { &(*raw).database }.take() {
                    Some(target) => target,
                    None => return boot::Poll::Ready(Err(crate::open::Error::AlreadyStarted)),
                };
                // SAFETY: successful Target consumption grants the sole native installation.
                (retry, stmts) = unsafe {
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
                (retry, stmts) = unsafe {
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
        let phase = loop {
            phase = match phase {
                Phase::Configure(mut opening, commands) => {
                    match opening.advance(native, source) {
                        Ok(Progress::Pending) => Phase::Configure(opening, commands),
                        Ok(Progress::Ready) => {
                            work.authorizer(native);
                            Phase::Commands(commands)
                        }
                        Err(sys::Failure::Native(fault)) if fault.is_busy() => {
                            match defer(retry, work, config, fault, now, budget.target().into()) {
                                task::Poll::Ready(Ok(())) => Phase::Configure(opening, commands),
                                task::Poll::Pending => break Phase::Configure(opening, commands),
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
                                task::Poll::Pending => break Phase::Commands(commands),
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
                    match stmts.prepare(native, work, config.stmt_bytes(), &mut used) {
                        Ok(true) => return boot::Poll::Ready(Ok(owner.ready())),
                        Ok(false) => Phase::Prepare(used),
                        Err(sys::Failure::Native(fault)) if fault.is_busy() => {
                            match defer(retry, work, config, fault, now, budget.target().into()) {
                                task::Poll::Ready(Ok(())) => Phase::Prepare(used),
                                task::Poll::Pending => break Phase::Prepare(used),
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
                Phase::Failing(error) => match stmts.retire_one(work) {
                    stmt::Inventory::Empty => {
                        return boot::Poll::Ready(Err(crate::open::Error::Step(error)));
                    }
                    stmt::Inventory::Populated => Phase::Failing(error),
                },
            };
            if budget.try_continue().is_none() {
                break phase;
            }
        };
        drop(scope);
        boot::Poll::Pending(Self::Active(owner, db, phase))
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

pub(crate) struct Opening {
    storage: database::Kind,
    options: options::OpenOptions,
    phase: Step,
}

enum Step {
    Limits,
    TemporaryStore,
    MainCache,
    /// Native connection and pager creation already enable cache spilling.
    TemporaryCache,
    Journal,
    JournalLimit,
    Mapped,
    Synchronous,
    Checkpoint,
    VerifyMapped,
    VerifyTemporaryStore,
    VerifyMainCache,
    VerifyTemporaryCache,
}

enum Progress {
    Pending,
    Ready,
}

impl Opening {
    fn new(storage: database::Kind, options: options::OpenOptions) -> Self {
        Self {
            storage,
            options,
            phase: Step::Limits,
        }
    }

    fn advance<I: catalogs::Catalog>(
        &mut self,
        db: &sys::Connection,
        source: ptr::NonNull<local::State<'_, I>>,
    ) -> Result<Progress, sys::Failure> {
        // SAFETY: the admitted opening owner retains these disjoint shared fields.
        let (work, config) =
            unsafe { (&(*source.as_ptr()).work, &(*source.as_ptr()).settings.config) };
        self.phase = match self.phase {
            Step::Limits => {
                let source = source.as_ptr();
                // SAFETY: opening alone owns lookaside. DB and Work are disjoint fields.
                let (aside, layout, values, sql) = unsafe {
                    (
                        &mut (*(*source).local.get()).lookaside,
                        (*(*source).local.get()).lookaside_layout,
                        (*source).settings.value_bytes,
                        (*source).settings.statement_sql_bytes,
                    )
                };
                db.lookaside(aside.as_mut_ptr(), layout)?;
                let max = db.limit(libsqlite3_sys::SQLITE_LIMIT_SQL_LENGTH, -1);
                if sql > max {
                    return Err(crate::Error::StatementSqlLimit {
                        requested: sql,
                        available: max,
                    }
                    .into());
                }
                db.limit(libsqlite3_sys::SQLITE_LIMIT_LENGTH, values);
                db.limit(libsqlite3_sys::SQLITE_LIMIT_ATTACHED, 0);
                db.limit(libsqlite3_sys::SQLITE_LIMIT_WORKER_THREADS, 0);
                db.limit(libsqlite3_sys::SQLITE_LIMIT_VDBE_OP, config.program_ops());
                Step::TemporaryStore
            }
            Step::TemporaryStore => {
                db.exec(work, "PRAGMA temp_store=FILE")?;
                Step::MainCache
            }
            Step::MainCache => {
                db.pragma(work, "cache_size", i64::from(-config.main_kib()))?;
                Step::TemporaryCache
            }
            Step::TemporaryCache => {
                db.pragma(work, "temp.cache_size", i64::from(-config.temp_kib()))?;
                Step::Journal
            }
            Step::Journal => {
                match self.storage {
                    database::Kind::File => self.options.set_journal(db, work)?,
                    database::Kind::Memory => {}
                }
                Step::JournalLimit
            }
            Step::JournalLimit => {
                match self.storage {
                    database::Kind::File => self.options.retain(db, work)?,
                    database::Kind::Memory => {}
                }
                Step::Mapped
            }
            Step::Mapped => {
                self.options.set_mapped(db, work, self.storage)?;
                Step::Synchronous
            }
            Step::Synchronous => {
                self.options.sync(db, work)?;
                Step::Checkpoint
            }
            Step::Checkpoint => {
                self.options.checkpoint(db)?;
                Step::VerifyMapped
            }
            Step::VerifyMapped => {
                let found = match self.storage {
                    database::Kind::File => db.query_i64(work, "PRAGMA mmap_size")?,
                    database::Kind::Memory => 0,
                };
                let expected = self.options.mapped(self.storage)?;
                if found != expected {
                    return Err(crate::Error::Mapped {
                        expected,
                        actual: found,
                    }
                    .into());
                }
                Step::VerifyTemporaryStore
            }
            Step::VerifyTemporaryStore => {
                let actual = db.query_i64(work, "PRAGMA temp_store")?;
                if actual != 1 {
                    return Err(crate::Error::TemporaryStore { actual }.into());
                }
                Step::VerifyMainCache
            }
            Step::VerifyMainCache => {
                let expected = i64::from(-config.main_kib());
                let actual = db.query_i64(work, "PRAGMA cache_size")?;
                if actual != expected {
                    return Err(crate::Error::MainCache { expected, actual }.into());
                }
                Step::VerifyTemporaryCache
            }
            Step::VerifyTemporaryCache => {
                let expected = i64::from(-config.temp_kib());
                let actual = db.query_i64(work, "PRAGMA temp.cache_size")?;
                if actual != expected {
                    return Err(crate::Error::TemporaryCache { expected, actual }.into());
                }
                return Ok(Progress::Ready);
            }
        };
        Ok(Progress::Pending)
    }
}
