use crate::{conn::sealed::db, db::config::schema};

/// how the file is opened
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Access {
    ReadOnly,
    ReadWrite,
    /// and makes the file when there is none
    Create,
}

/// what makes a write whole or undone
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JournalMode {
    /// a journal for each write, which goes with it
    Delete,
    /// a log of many writes beside which others read, cut to this `journal_size_limit`
    Wal(crate::Bytes),
}

/// how often SQLite waits for the disk: `Extra` keeps every committed write through a power cut
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Synchronous {
    Off,
    Normal,
    Full,
    Extra,
}

/// the PRAGMA of a connection, foreign keys are always on
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Options {
    pub access: Access,
    pub journal_mode: JournalMode,
    pub synchronous: Synchronous,
    pub mmap_size: crate::Bytes,
    /// in whole KiB
    pub cache_size: crate::Bytes,
}

impl Default for Options {
    fn default() -> Self {
        use crate::defaults::OPTIONS;
        OPTIONS
    }
}

impl Options {
    /// and gives what the file needs to come to the program's version
    pub(super) fn apply(
        &self,
        db: &db::Db,
        schema: Option<&crate::Schema>,
    ) -> Result<Option<schema::Upgrade>, crate::Error> {
        db.keys(true)?;
        db.exec(&format!("PRAGMA cache_size=-{}", self.cache_size.0 / 1024))?;
        let mapped = self.mmap_size.0;
        if db.integer("mmap_size", &format!("PRAGMA mmap_size={mapped}"))? != mapped {
            return Err(crate::Error::Setting("mmap_size"));
        }
        db.exec(match self.synchronous {
            Synchronous::Off => "PRAGMA synchronous=OFF",
            Synchronous::Normal => "PRAGMA synchronous=NORMAL",
            Synchronous::Full => "PRAGMA synchronous=FULL",
            Synchronous::Extra => "PRAGMA synchronous=EXTRA",
        })?;
        if matches!(self.access, Access::ReadOnly) {
            return Ok(None);
        }
        // before `journal_mode`, which writes into a file that may be of another program
        let upgrade = match schema {
            Some(schema) => schema.upgrade(crate::Schema::version(db)?, self.access)?,
            None => None,
        };
        let limit = match self.journal_mode {
            JournalMode::Delete => {
                db.journal("PRAGMA journal_mode=DELETE", "delete")?;
                0
            }
            JournalMode::Wal(bytes) => {
                db.journal("PRAGMA journal_mode=WAL", "wal")?;
                bytes.0
            }
        };
        let sql = format!("PRAGMA journal_size_limit={limit}");
        if db.integer("journal_size_limit", &sql)? != limit {
            return Err(crate::Error::Setting("journal_size_limit"));
        }
        Ok(upgrade)
    }
}
