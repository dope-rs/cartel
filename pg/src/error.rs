use crate::{login, value};
use cartel_core::feed;
use dope_fiber::{ask, time};
use dope_manifold::desk;
use std::{error, fmt, num};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Send(value::Refused),
    /// no connection stands, so nobody has judged the question
    Fault(crate::Fault),
    Full(ask::Full),
    Late(time::Elapsed),
    Unknown {
        name: &'static str,
        why: Option<crate::Fault>,
    },
    Lagged(num::NonZeroU64),
    Login(login::Fault),
    Missing,
    Aborted,
    Depth,
    Many,
    /// the answer is longer than `most`
    Long,
    Database(crate::Report),
    Statement {
        name: &'static str,
        sql: &'static str,
        report: crate::Report,
    },
    Broken(&'static str),
    Order {
        tag: u8,
    },
    Value {
        column: usize,
        cause: value::Cause,
    },
    Own(value::Cause),
    Params {
        name: &'static str,
        wanted: usize,
        found: u16,
    },
    Columns {
        name: &'static str,
        wanted: usize,
        found: u16,
    },
    Type {
        name: &'static str,
        column: usize,
        wanted: u32,
        found: u32,
    },
    Calls {
        name: &'static str,
        call: &'static str,
        home: Box<str>,
    },
}

impl Error {
    fn code(&self) -> Option<&str> {
        match self {
            Self::Database(report) | Self::Statement { report, .. } => Some(report.code()),
            _ => None,
        }
    }

    pub(crate) fn why(&self) -> String {
        match self {
            Self::Statement { report, .. } => match report.hint() {
                Some(hint) => format!("{report}, {hint}"),
                None => report.to_string(),
            },
            Self::Params { wanted, found, .. } => {
                format!("declares {wanted} arguments, its text has {found}")
            }
            Self::Columns { wanted, found, .. } => {
                format!("needs {wanted} columns, its text gives {found}")
            }
            Self::Type {
                column,
                wanted,
                found,
                ..
            } => {
                use crate::value::Kind;
                let (found, wanted) = (Kind(*found), Kind(*wanted));
                format!("column {column} is {found}, the program declares {wanted}")
            }
            Self::Calls { call, home, .. } => format!(
                "calls {home}(), a function of this database that may write: `#[write]` above the query if it does, `#[read]` if it only reads, `pg_catalog.{call}()` if PostgreSQL's own is meant"
            ),
            other => other.to_string(),
        }
    }

    pub(crate) fn statement(&self) -> Option<&'static str> {
        match self {
            Self::Statement { name, .. }
            | Self::Params { name, .. }
            | Self::Columns { name, .. }
            | Self::Type { name, .. }
            | Self::Calls { name, .. } => Some(name),
            _ => None,
        }
    }

    pub fn is_unique_violation(&self) -> bool {
        self.code() == Some("23505")
    }

    pub fn is_foreign_key_violation(&self) -> bool {
        self.code() == Some("23503")
    }

    pub fn is_serialization_failure(&self) -> bool {
        self.code() == Some("40001")
    }

    pub fn is_deadlock_detected(&self) -> bool {
        self.code() == Some("40P01")
    }

    pub fn is_transaction_resolution_unknown(&self) -> bool {
        matches!(self, Self::Unknown { .. }) || self.code() == Some("08007")
    }

    pub fn is_unavailable(&self) -> bool {
        match self {
            Self::Statement { report, .. } => report.is_passing(),
            Self::Fault(fault) => !matches!(fault, crate::Fault::Tls(_) | crate::Fault::Broken(_)),
            Self::Late(_) => true,
            _ => false,
        }
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        if self.is_unavailable() {
            use dope::Away;
            Some(&Away)
        } else if self.is_transaction_resolution_unknown() {
            use dope::Unsure;
            Some(&Unsure)
        } else {
            None
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Send(reason) => reason.fmt(f),
            Self::Fault(fault) => fault.fmt(f),
            Self::Full(full) => full.fmt(f),
            Self::Late(_) => f.write_str("PostgreSQL query timed out"),
            Self::Unknown { name, why } => {
                if !name.is_empty() {
                    write!(f, "{name}: ")?;
                }
                f.write_str("transaction resolution unknown, ")?;
                match why {
                    Some(fault) => fault.fmt(f)?,
                    None => f.write_str("no answer in the time given")?,
                }
                f.write_str(": it may have been done")
            }
            Self::Lagged(count) => write!(
                f,
                "missed {count} notifications, this listener was too slow for them"
            ),
            Self::Login(fault) => fault.fmt(f),
            Self::Missing => f.write_str("expected a matching row"),
            Self::Aborted => f.write_str("PostgreSQL rolled back the transaction at commit"),
            Self::Depth => f.write_str("a transaction supports at most 255 nested savepoints"),
            Self::Many => {
                f.write_str("more than one row where one is declared, LIMIT 1 takes the first")
            }
            Self::Long => {
                use crate::defaults::{ANSWER, WRITTEN};
                write!(
                    f,
                    "the answer is longer than `most` allows, {} KiB unless stated and at least {} MiB for a write: set a LIMIT, state `most` or declare a Stream",
                    ANSWER >> 10,
                    WRITTEN >> 20
                )
            }
            Self::Database(report) => report.fmt(f),
            Self::Statement { name, sql, report } => {
                write!(f, "{name} is refused, {report}: {sql}")
            }
            Self::Broken(why) => write!(f, "cannot go on with PostgreSQL: {why}"),
            Self::Order { tag } => write!(f, "unexpected PostgreSQL message {}", char::from(*tag)),
            Self::Value { column, cause } => write!(f, "column {column} has {cause}"),
            Self::Own(cause) => write!(f, "a column cannot be kept: {cause}"),
            Self::Params { name, .. }
            | Self::Columns { name, .. }
            | Self::Type { name, .. }
            | Self::Calls { name, .. } => write!(f, "{name} {}", self.why()),
        }
    }
}

impl From<crate::Fault> for Error {
    fn from(fault: crate::Fault) -> Self {
        match fault {
            crate::Fault::Many => Self::Many,
            crate::Fault::Undone => Self::Aborted,
            crate::Fault::Miss(desk::Miss::Long) => Self::Long,
            crate::Fault::Denied(cause) if cause.statement().is_some() => cause.clone(),
            fault => Self::Fault(fault),
        }
    }
}

impl From<feed::Gap<crate::Report>> for Error {
    fn from(gap: feed::Gap<crate::Report>) -> Self {
        match gap {
            feed::Gap::Lost => Self::Fault(desk::Miss::Lost.into()),
            feed::Gap::Missed(count) => Self::Lagged(count),
            feed::Gap::Refused(report) => Self::Database(report),
        }
    }
}

impl From<ask::Full> for Error {
    fn from(full: ask::Full) -> Self {
        Self::Full(full)
    }
}

impl From<time::Elapsed> for Error {
    fn from(late: time::Elapsed) -> Self {
        if late.sent {
            Self::Unknown {
                name: "",
                why: None,
            }
        } else {
            Self::Late(late)
        }
    }
}

impl From<login::Fault> for Error {
    fn from(fault: login::Fault) -> Self {
        Self::Login(fault)
    }
}
