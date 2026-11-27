use crate::options::{Checkpoint, Journal, OpenOptions};
use crate::{api::work, database, open::journal, sys};

impl OpenOptions {
    pub(crate) fn set_journal(
        &self,
        db: &sys::Connection,
        work: &work::Work,
    ) -> Result<(), sys::Failure> {
        let (sql, expected) = match self.journal {
            Journal::Rollback => ("PRAGMA journal_mode=DELETE", journal::Mode::Delete),
            Journal::Wal(_) => ("PRAGMA journal_mode=WAL", journal::Mode::Wal),
        };
        let actual = db.journal(work, sql)?;
        if actual != expected {
            return Err(crate::Error::Journal { expected, actual }.into());
        }
        Ok(())
    }

    pub(crate) fn retain(
        &self,
        db: &sys::Connection,
        work: &work::Work,
    ) -> Result<(), sys::Failure> {
        if let Journal::Wal(wal) = self.journal
            && let Some(value) = wal.retained_bytes
        {
            if value > i64::MAX as u64 {
                return Err(crate::Error::JournalBytes { value }.into());
            }
            let bytes = value as i64;
            db.pragma(work, "journal_size_limit", bytes)?;
        }
        Ok(())
    }

    pub(crate) fn set_mapped(
        &self,
        db: &sys::Connection,
        work: &work::Work,
        kind: database::Kind,
    ) -> Result<(), sys::Failure> {
        db.pragma(work, "mmap_size", self.mapped(kind)?)
    }

    pub(crate) fn sync(&self, db: &sys::Connection, work: &work::Work) -> Result<(), sys::Failure> {
        db.pragma(work, "synchronous", i64::from(self.synchronous.value()))
    }

    pub(crate) fn checkpoint(&self, db: &sys::Connection) -> Result<(), crate::Error> {
        if let Journal::Wal(wal) = self.journal {
            let pages = match wal.checkpoint {
                Checkpoint::Auto => 1_000,
                Checkpoint::Pages(pages) => pages.get(),
                Checkpoint::Manual => 0,
            };
            if pages > i32::MAX as u32 {
                return Err(crate::Error::CheckpointPages { value: pages });
            }
            db.autocheckpoint(pages as i32);
        }
        Ok(())
    }

    pub(crate) fn mapped(&self, kind: database::Kind) -> Result<i64, crate::Error> {
        match kind {
            database::Kind::Memory => Ok(0),
            database::Kind::File => {
                let value = self.mapped_bytes;
                if value > i64::MAX as u64 {
                    return Err(crate::Error::MappedBytes { value });
                }
                Ok(value as i64)
            }
        }
    }
}
