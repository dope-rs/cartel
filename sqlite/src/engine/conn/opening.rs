use crate::{api::work, catalogs, database, options, runtime::local, sys};
use dope_core::executor::root;
use std::{mem, task::Poll};
use sys::{Failure, Sql};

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
    Synchronous(Option<i64>),
    Checkpoint(Option<i64>),
    VerifyMapped(Option<i64>),
    VerifyTemporaryStore,
    VerifyMainCache,
    VerifyTemporaryCache,
}

impl Opening {
    pub(super) fn new(storage: database::Kind, options: options::OpenOptions) -> Self {
        Self {
            storage,
            options,
            phase: Step::Limits,
        }
    }

    pub(super) fn configure<I: catalogs::Catalog>(
        &mut self,
        db: &sys::Connection,
        source: &local::State<'_, I>,
        budget: root::Budget<'_, '_>,
    ) -> Result<Poll<()>, sys::Failure> {
        let work = &source.work;
        let config = &source.config;
        loop {
            self.phase = match self.phase {
                Step::Limits => {
                    let (span, aside) = &source.buffers.lookaside;
                    db.lookaside(span.base().as_ptr(), *aside)?;
                    let sql = config.sql_bytes();
                    let max = db.limit(libsqlite3_sys::SQLITE_LIMIT_SQL_LENGTH, -1);
                    if sql > max {
                        return Err(crate::Error::StatementSqlLimit {
                            requested: sql,
                            available: max,
                        }
                        .into());
                    }
                    db.limit(libsqlite3_sys::SQLITE_LIMIT_ATTACHED, 0);
                    db.limit(libsqlite3_sys::SQLITE_LIMIT_WORKER_THREADS, 0);
                    db.limit(libsqlite3_sys::SQLITE_LIMIT_VDBE_OP, config.program_ops());
                    Step::TemporaryStore
                }
                Step::TemporaryStore => {
                    db.exec(work, Sql::TEMP_FILE)?;
                    Step::MainCache
                }
                Step::MainCache => {
                    db.pragma(work, c"cache_size", i64::from(-config.main_kib()))?;
                    Step::TemporaryCache
                }
                Step::TemporaryCache => {
                    db.pragma(work, c"temp.cache_size", i64::from(-config.temp_kib()))?;
                    match self.storage {
                        database::Kind::File => Step::Journal,
                        database::Kind::Memory => Step::Mapped,
                    }
                }
                Step::Journal => {
                    self.options.set_journal(db, work)?;
                    Step::JournalLimit
                }
                Step::JournalLimit => {
                    self.options.retain(db, work)?;
                    Step::Mapped
                }
                Step::Mapped => Step::Synchronous(self.mapped(db, work)?),
                Step::Synchronous(actual) => {
                    self.options.sync(db, work)?;
                    match self.storage {
                        database::Kind::File => Step::Checkpoint(actual),
                        database::Kind::Memory => Step::VerifyTemporaryStore,
                    }
                }
                Step::Checkpoint(actual) => {
                    self.options.checkpoint(db)?;
                    Step::VerifyMapped(actual)
                }
                Step::VerifyMapped(actual) => {
                    let actual = actual.ok_or(crate::Error::QueryReturnedNoRows)?;
                    let expected = self.options.mapped_bytes as i64;
                    if actual != expected {
                        return Err(crate::Error::Mapped { expected, actual }.into());
                    }
                    Step::VerifyTemporaryStore
                }
                Step::VerifyTemporaryStore => {
                    let actual = db.integer(work, Sql::TEMP_STORE)?;
                    if actual != 1 {
                        return Err(crate::Error::TemporaryStore { actual }.into());
                    }
                    Step::VerifyMainCache
                }
                Step::VerifyMainCache => {
                    let expected = i64::from(-config.main_kib());
                    let actual = db.integer(work, Sql::MAIN_CACHE)?;
                    if actual != expected {
                        return Err(crate::Error::MainCache { expected, actual }.into());
                    }
                    Step::VerifyTemporaryCache
                }
                Step::VerifyTemporaryCache => {
                    let expected = i64::from(-config.temp_kib());
                    let actual = db.integer(work, Sql::TEMP_CACHE)?;
                    if actual != expected {
                        return Err(crate::Error::TemporaryCache { expected, actual }.into());
                    }
                    return Ok(Poll::Ready(()));
                }
            };
            if budget.try_continue().is_none() {
                return Ok(Poll::Pending);
            }
        }
    }

    fn mapped(&self, db: &sys::Connection, work: &work::Work) -> Result<Option<i64>, Failure> {
        if let database::Kind::Memory = self.storage {
            return db.exec(work, Sql::MMAP_OFF).map(|()| None);
        }
        let value = self.options.mapped_bytes;
        let bytes = i64::try_from(value).map_err(|_range| crate::Error::MappedBytes { value })?;
        let mut buffer = [mem::MaybeUninit::uninit(); _];
        let sql = Sql::pragma(work, &mut buffer, c"mmap_size", bytes)?;
        let mut stmt = db.transient::<false>(work, sql)?;
        match stmt.integer() {
            Err(Failure::Final(crate::Error::QueryReturnedNoRows)) => {
                sys::finish(work, stmt, Ok(None))
            }
            value => sys::complete::<true, _>(work, stmt, value.map(Some)),
        }
    }
}
