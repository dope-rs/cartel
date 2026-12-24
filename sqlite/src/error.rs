use crate::value;
use dope_fiber::{ask, time};
use std::{error, fmt};

/// why an opening or a statement came to no good end
#[derive(Debug)]
pub enum Error {
    Database(Box<crate::Report>),
    /// a write failed and SQLite has kept this many of its rows
    Partial(i64, Box<crate::Report>),
    Elapsed(time::Elapsed),
    Full(ask::Full),
    Value(value::Cause),
    Rows,
    Missing,
    Many,
    Aborted,
    Closed,
    Busy,
    Held,
    Build,
    Path,
    Readonly,
    Setting(&'static str),
    Version(i32),
    Refused(crate::Refusals),
    Index(u16),
    Rollback(Box<(Self, Self)>),
}

impl Error {
    pub(crate) fn refusal(
        self,
        name: &'static str,
        sql: &'static str,
    ) -> Result<crate::Refusal, Self> {
        use libsqlite3_sys::{SQLITE_ERROR, SQLITE_TOOBIG};
        match self {
            Self::Database(report) if matches!(report.code & 255, SQLITE_ERROR | SQLITE_TOOBIG) => {
                let why = report.message;
                Ok(crate::Refusal { name, sql, why })
            }
            other => Err(other),
        }
    }

    pub(crate) fn after(self, end: Result<(), Self>) -> Self {
        match end {
            Ok(()) => self,
            Err(end) => Self::Rollback(Box::new((self, end))),
        }
    }

    pub fn is_unique_violation(&self) -> bool {
        use libsqlite3_sys::{SQLITE_CONSTRAINT_PRIMARYKEY, SQLITE_CONSTRAINT_UNIQUE};
        matches!(self, Self::Database(report)
            if matches!(report.code, SQLITE_CONSTRAINT_PRIMARYKEY | SQLITE_CONSTRAINT_UNIQUE))
    }

    pub fn is_foreign_key_violation(&self) -> bool {
        use libsqlite3_sys::SQLITE_CONSTRAINT_FOREIGNKEY;
        matches!(self, Self::Database(report) if report.code == SQLITE_CONSTRAINT_FOREIGNKEY)
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        use dope::Away;
        match self {
            Self::Busy => Some(&Away),
            Self::Elapsed(late) => late.source(),
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(report) => {
                let crate::Report {
                    code,
                    action,
                    message,
                } = &**report;
                write!(f, "SQLite {action:?} failed ({code}) with {message}")
            }
            Self::Partial(count, report) => write!(
                f,
                "{}, and SQLite has kept the first {count} rows of the statement: a table that it writes is declared ON CONFLICT FAIL",
                report.message
            ),
            Self::Elapsed(_) => f.write_str("the SQLite call timed out"),
            Self::Full(ask::Full(1)) => f.write_str("the stage runs another statement"),
            Self::Full(full) => full.fmt(f),
            Self::Value(cause) => cause.fmt(f),
            Self::Rows => f.write_str("the SQLite result has more rows than Limits::rows"),
            Self::Missing => f.write_str("the statement did not reach a required row"),
            Self::Many => f.write_str("the statement returned too many rows"),
            Self::Aborted => f.write_str("SQLite rolled back the transaction or the savepoint"),
            Self::Closed => f.write_str("the SQLite operation already ended"),
            Self::Busy => f.write_str("SQLite is busy, retry when the lock clears"),
            Self::Held => f.write_str("the SQLite statement held the worker beyond Limits::hold"),
            Self::Build => f.write_str("SQLite is built for one thread (SQLITE_THREADSAFE=0)"),
            Self::Path => f.write_str("name a file for SQLite, not :memory:, and without a NUL"),
            Self::Readonly => f.write_str("SQLite needs a writable database file"),
            Self::Setting(name) => write!(f, "SQLite could not apply {name}"),
            Self::Version(n) => write!(f, "no migration from schema version {n}"),
            Self::Refused(list) => list.fmt(f),
            Self::Index(n) => write!(f, "catalog has no statement at {n}"),
            Self::Rollback(pair) => write!(f, "{} and rollback failed ({})", pair.0, pair.1),
        }
    }
}

impl From<value::Cause> for Error {
    fn from(cause: value::Cause) -> Self {
        Self::Value(cause)
    }
}

impl From<time::Elapsed> for Error {
    fn from(late: time::Elapsed) -> Self {
        Self::Elapsed(late)
    }
}

const _: () = assert!(size_of::<Error>() == 24);
