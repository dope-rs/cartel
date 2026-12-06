use crate::{catalogs, database, options, runtime::local, sys};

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

pub(super) enum Progress {
    Pending,
    Ready,
}

impl Opening {
    pub(super) fn new(storage: database::Kind, options: options::OpenOptions) -> Self {
        Self {
            storage,
            options,
            phase: Step::Limits,
        }
    }

    pub(super) fn advance<I: catalogs::Catalog>(
        &mut self,
        db: &sys::Connection,
        source: &local::State<'_, I>,
    ) -> Result<Progress, sys::Failure> {
        let work = &source.work;
        let config = &source.settings.config;
        self.phase = match self.phase {
            Step::Limits => {
                db.lookaside(source.lookaside.0.base().as_ptr(), source.lookaside.1)?;
                let sql = source.settings.statement_sql_bytes;
                let max = db.limit(libsqlite3_sys::SQLITE_LIMIT_SQL_LENGTH, -1);
                if sql > max {
                    return Err(crate::Error::StatementSqlLimit {
                        requested: sql,
                        available: max,
                    }
                    .into());
                }
                db.limit(
                    libsqlite3_sys::SQLITE_LIMIT_LENGTH,
                    source.settings.value_bytes,
                );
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
