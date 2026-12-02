use crate::{catalogs, database, options, runtime, sys};
use runtime::local;
use std::ptr;

pub(crate) struct Opening {
    storage: database::Kind,
    options: options::OpenOptions,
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

impl Opening {
    pub(super) fn new(storage: database::Kind, options: options::OpenOptions) -> Self {
        Self {
            storage,
            options,
            phase: Phase::Configure(Configure::Limits),
        }
    }

    pub(super) fn configure_next<I: catalogs::Catalog>(
        &mut self,
        db: &sys::Connection,
        source: ptr::NonNull<local::State<'_, I>>,
    ) -> Result<Progress, sys::Failure> {
        match self.phase {
            Phase::Configure(step) => self.configure(step, db, source),
            Phase::Settings(step) => self.settings(step, db, source),
            Phase::Verify(step) => self.verify(step, db, source),
        }
    }

    fn configure<I: catalogs::Catalog>(
        &mut self,
        step: Configure,
        db: &sys::Connection,
        source: ptr::NonNull<local::State<'_, I>>,
    ) -> Result<Progress, sys::Failure> {
        // SAFETY: the admitted opening owner retains these disjoint shared fields.
        let (work, config) = unsafe { (&(*source.as_ptr()).work, &(*source.as_ptr()).config) };
        self.phase = Phase::Configure(match step {
            Configure::Limits => {
                self.limits(db, source)?;
                Configure::TemporaryStore
            }
            Configure::TemporaryStore => {
                db.exec(work, "PRAGMA temp_store=FILE")?;
                Configure::MainCache
            }
            Configure::MainCache => {
                db.pragma(work, "cache_size", i64::from(-config.main_kib()))?;
                Configure::TemporaryCache
            }
            Configure::TemporaryCache => {
                db.pragma(work, "temp.cache_size", i64::from(-config.temp_kib()))?;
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
        db: &sys::Connection,
        source: ptr::NonNull<local::State<'_, I>>,
    ) -> Result<Progress, sys::Failure> {
        // SAFETY: the admitted opening owner retains these disjoint shared fields.
        let work = unsafe { &(*source.as_ptr()).work };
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
        db: &sys::Connection,
        source: ptr::NonNull<local::State<'_, I>>,
    ) -> Result<Progress, sys::Failure> {
        // SAFETY: the admitted opening owner retains these disjoint shared fields.
        let (work, config) = unsafe { (&(*source.as_ptr()).work, &(*source.as_ptr()).config) };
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
                let expected = i64::from(-config.main_kib());
                let actual = db.query_i64(work, "PRAGMA cache_size")?;
                if actual != expected {
                    return Err(crate::Error::MainCache { expected, actual }.into());
                }
                self.phase = Phase::Verify(Verify::TemporaryCache);
            }
            Verify::TemporaryCache => {
                let expected = i64::from(-config.temp_kib());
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
        db: &sys::Connection,
        source: ptr::NonNull<local::State<'_, I>>,
    ) -> Result<(), sys::Failure> {
        let source = source.as_ptr();
        // SAFETY: opening alone owns lookaside. DB and Work are disjoint fields.
        let (lookaside, layout, value_bytes, sql_bytes, config) = unsafe {
            (
                &mut (*(*source).local.get()).lookaside,
                (*(*source).local.get()).lookaside_layout,
                (*source).value_bytes,
                (*source).statement_sql_bytes,
                &(*source).config,
            )
        };
        db.lookaside(lookaside.as_mut_ptr(), layout)?;
        let max = db.limit(libsqlite3_sys::SQLITE_LIMIT_SQL_LENGTH, -1);
        if sql_bytes > max {
            return Err(crate::Error::StatementSqlLimit {
                requested: sql_bytes,
                available: max,
            }
            .into());
        }
        db.limit(libsqlite3_sys::SQLITE_LIMIT_LENGTH, value_bytes);
        db.limit(libsqlite3_sys::SQLITE_LIMIT_ATTACHED, 0);
        db.limit(libsqlite3_sys::SQLITE_LIMIT_WORKER_THREADS, 0);
        db.limit(libsqlite3_sys::SQLITE_LIMIT_VDBE_OP, config.program_ops());
        Ok(())
    }
}
