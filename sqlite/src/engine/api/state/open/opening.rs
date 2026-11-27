use crate::{api, catalogs, conn, database, options, runtime, sys};
use runtime::local;
use std::pin;

pub(super) struct Opening<'local, 'd: 'local> {
    lookaside: &'local mut runtime::raw::Span,
    lookaside_layout: crate::memory::Lookaside,
    value_bytes: i32,
    statement_sql_bytes: i32,
    storage: database::Kind,
    options: options::OpenOptions,
    commands: sys::Commands<'d>,
    phase: Phase,
}

enum Phase {
    Configure(Configure),
    Settings(Settings),
    Verify(Verify),
}

#[derive(Clone, Copy)]
enum Configure {
    Limits,
    TemporaryStore,
    MainCache,
    TemporaryCache,
}

#[derive(Clone, Copy)]
enum Settings {
    Journal,
    JournalLimit,
    Mapped,
    Synchronous,
    Checkpoint,
}

#[derive(Clone, Copy)]
enum Verify {
    Mapped,
    TemporaryStore,
    MainCache,
    TemporaryCache,
}

pub(super) enum Progress {
    Pending,
    Ready,
}

impl<'local, 'd: 'local> Opening<'local, 'd> {
    pub(super) fn new<I: catalogs::Catalog>(
        local: pin::Pin<&'local local::State<'d, I>>,
        report: &'local mut crate::open::Completion,
    ) -> Result<(Self, conn::Installed<'local, 'd, I, true>), crate::open::Error> {
        let (database, lease, vacant) = local.try_lease(report)?;
        let _scope = lease.work().heap.enter();
        let (location, options, commands) = database.into_parts();
        let flags = match &location {
            database::Location::File(_) => options.flags(),
            database::Location::Memory => 0,
        };
        let storage = location.kind();
        let db = match &location {
            database::Location::File(path) => sys::Connection::open(&path.0, flags)?,
            database::Location::Memory => sys::Connection::open(
                c":memory:",
                libsqlite3_sys::SQLITE_OPEN_READWRITE | libsqlite3_sys::SQLITE_OPEN_CREATE,
            )?,
        };
        let (owner, lookaside, lookaside_layout) = lease.open(db, vacant)?;
        Ok((
            Self {
                lookaside,
                lookaside_layout,
                value_bytes: local.value_bytes(),
                statement_sql_bytes: local.sql_bytes(),
                storage,
                options,
                commands,
                phase: Phase::Configure(Configure::Limits),
            },
            owner,
        ))
    }

    pub(super) fn configure_next<I: catalogs::Catalog>(
        &mut self,
        state: &mut api::State<'_, '_, I>,
    ) -> Result<Progress, sys::Failure> {
        match self.phase {
            Phase::Configure(step) => self.configure(step, state),
            Phase::Settings(step) => self.settings(step, state),
            Phase::Verify(step) => self.verify(step, state),
        }
    }

    pub(super) fn command<I: catalogs::Catalog>(
        &mut self,
        state: &mut api::State<'_, '_, I>,
    ) -> Result<Progress, sys::Failure> {
        let Some((sql, tail)) = self.commands.split_first() else {
            return Ok(Progress::Ready);
        };
        state.db.execute(state.work(), sql)?;
        self.commands = tail;
        Ok(Progress::Pending)
    }

    fn configure<I: catalogs::Catalog>(
        &mut self,
        step: Configure,
        state: &mut api::State<'_, '_, I>,
    ) -> Result<Progress, sys::Failure> {
        let db = state.db;
        let work = state.work();
        self.phase = Phase::Configure(match step {
            Configure::Limits => {
                self.limits(state)?;
                Configure::TemporaryStore
            }
            Configure::TemporaryStore => {
                db.exec(work, "PRAGMA temp_store=FILE")?;
                Configure::MainCache
            }
            Configure::MainCache => {
                db.pragma(work, "cache_size", i64::from(-state.config().main_kib()))?;
                Configure::TemporaryCache
            }
            Configure::TemporaryCache => {
                db.pragma(
                    work,
                    "temp.cache_size",
                    i64::from(-state.config().temp_kib()),
                )?;
                // Native connection and pager creation already enable cache spilling.
                self.phase = Phase::Settings(Settings::Journal);
                return Ok(Progress::Pending);
            }
        });
        Ok(Progress::Pending)
    }

    fn settings<I: catalogs::Catalog>(
        &mut self,
        step: Settings,
        state: &mut api::State<'_, '_, I>,
    ) -> Result<Progress, sys::Failure> {
        let db = state.db;
        let work = state.work();
        self.phase = Phase::Settings(match step {
            Settings::Journal => {
                match self.storage {
                    database::Kind::File => self.options.set_journal(db, work)?,
                    database::Kind::Memory => {}
                }
                Settings::JournalLimit
            }
            Settings::JournalLimit => {
                match self.storage {
                    database::Kind::File => self.options.retain(db, work)?,
                    database::Kind::Memory => {}
                }
                Settings::Mapped
            }
            Settings::Mapped => {
                self.options.set_mapped(db, work, self.storage)?;
                Settings::Synchronous
            }
            Settings::Synchronous => {
                self.options.sync(db, work)?;
                Settings::Checkpoint
            }
            Settings::Checkpoint => {
                self.options.checkpoint(db)?;
                self.phase = Phase::Verify(Verify::Mapped);
                return Ok(Progress::Pending);
            }
        });
        Ok(Progress::Pending)
    }

    fn verify<I: catalogs::Catalog>(
        &mut self,
        step: Verify,
        state: &mut api::State<'_, '_, I>,
    ) -> Result<Progress, sys::Failure> {
        let db = state.db;
        let work = state.work();
        match step {
            Verify::Mapped => {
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
                self.phase = Phase::Verify(Verify::TemporaryStore);
            }
            Verify::TemporaryStore => {
                let actual = db.query_i64(work, "PRAGMA temp_store")?;
                if actual != 1 {
                    return Err(crate::Error::TemporaryStore { actual }.into());
                }
                self.phase = Phase::Verify(Verify::MainCache);
            }
            Verify::MainCache => {
                let expected = i64::from(-state.config().main_kib());
                let actual = db.query_i64(work, "PRAGMA cache_size")?;
                if actual != expected {
                    return Err(crate::Error::MainCache { expected, actual }.into());
                }
                self.phase = Phase::Verify(Verify::TemporaryCache);
            }
            Verify::TemporaryCache => {
                let expected = i64::from(-state.config().temp_kib());
                let actual = db.query_i64(work, "PRAGMA temp.cache_size")?;
                if actual != expected {
                    return Err(crate::Error::TemporaryCache { expected, actual }.into());
                }
                return Ok(Progress::Ready);
            }
        }
        Ok(Progress::Pending)
    }

    fn limits<I: catalogs::Catalog>(
        &mut self,
        state: &mut api::State<'_, '_, I>,
    ) -> Result<(), sys::Failure> {
        state
            .db
            .lookaside(self.lookaside.as_mut_ptr(), self.lookaside_layout)?;
        let max = state.db.limit(libsqlite3_sys::SQLITE_LIMIT_SQL_LENGTH, -1);
        if self.statement_sql_bytes > max {
            return Err(crate::Error::StatementSqlLimit {
                requested: self.statement_sql_bytes,
                available: max,
            }
            .into());
        }
        state
            .db
            .limit(libsqlite3_sys::SQLITE_LIMIT_LENGTH, self.value_bytes);
        state.db.limit(libsqlite3_sys::SQLITE_LIMIT_ATTACHED, 0);
        state
            .db
            .limit(libsqlite3_sys::SQLITE_LIMIT_WORKER_THREADS, 0);
        state.db.limit(
            libsqlite3_sys::SQLITE_LIMIT_VDBE_OP,
            state.config().program_ops(),
        );
        Ok(())
    }
}
