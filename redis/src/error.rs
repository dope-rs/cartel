use cartel_core::feed;
use dope_fiber::ask;
use dope_manifold::desk;
use o3::proof::outcome;
use std::{error, fmt, num};

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// no connection stands, so nobody has judged the command
    Fault(crate::Fault),
    Full(ask::Full),
    Late,
    /// the reply is longer than `most`
    Long,
    Unknown {
        name: String,
        why: Option<crate::Fault>,
    },
    Lagged(num::NonZeroU64),
    Watched,
    Apart(crate::Report),
    Held,
    Multi,
    Stream,
    Database(crate::Report),
    Connect {
        wanted: Box<str>,
        found: Box<str>,
    },
    Form {
        wanted: &'static str,
        found: &'static str,
    },
    Broken {
        at: usize,
    },
    Room {
        need: usize,
        spare: usize,
    },
    Words {
        told: usize,
        written: usize,
    },
    Ttl(std::time::Duration),
}

impl From<crate::Fault> for Error {
    fn from(fault: crate::Fault) -> Self {
        match fault {
            crate::Fault::Miss(desk::Miss::Long) => Self::Long,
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

impl From<outcome::Dearth<usize, usize>> for Error {
    fn from(short: outcome::Dearth<usize, usize>) -> Self {
        let outcome::Dearth { need, spare } = short;
        Self::Room { need, spare }
    }
}

impl From<dope_fiber::time::Elapsed> for Error {
    fn from(late: dope_fiber::time::Elapsed) -> Self {
        if late.sent {
            Self::Unknown {
                name: String::new(),
                why: None,
            }
        } else {
            Self::Late
        }
    }
}

impl Error {
    pub(crate) fn refused(text: &[u8]) -> Self {
        Self::Database(crate::Report::new(text))
    }

    pub fn is_unavailable(&self) -> bool {
        use crate::report::LATER;
        match self {
            Self::Database(report) => LATER.contains(&report.code()),
            Self::Fault(fault) => !matches!(fault, crate::Fault::Tls(_) | crate::Fault::Broken(_)),
            Self::Late => true,
            _ => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fault(fault) => fault.fmt(f),
            Self::Full(full) => full.fmt(f),
            Self::Late => f.write_str("Redis command timed out"),
            Self::Long => {
                use crate::defaults::{ANSWER, WRITTEN};
                write!(
                    f,
                    "the reply is longer than `most` allows, {} KiB unless stated and at least {} MiB for a write: ask for less or state `most(bytes)`",
                    ANSWER >> 10,
                    WRITTEN >> 20
                )
            }
            Self::Unknown { name, why } => {
                if !name.is_empty() {
                    write!(f, "{name}: ")?;
                }
                f.write_str("the command may have run, ")?;
                match why {
                    Some(fault) => fault.fmt(f),
                    None => f.write_str("no answer in the time given"),
                }
            }
            Self::Lagged(count) => write!(
                f,
                "missed {count} messages, this subscriber was too slow for them"
            ),
            Self::Held => {
                f.write_str("this command holds its connection, take one by connection()")
            }
            Self::Multi => f.write_str(
                "this command belongs to a transaction, give what it is made of to multi()",
            ),
            Self::Apart(reason) => write!(
                f,
                "Redis refused MULTI with {}, and its commands ran one by one",
                reason.message()
            ),
            Self::Stream => f.write_str(
                "this command turns its connection into a stream, for SUBSCRIBE and PSUBSCRIBE declare a redis::PubSub",
            ),
            Self::Watched => f.write_str("a watched Redis key changed before EXEC"),
            Self::Database(reason) => {
                write!(f, "Redis refused the command with {}", reason.message())
            }
            Self::Connect { wanted, found } => {
                write!(
                    f,
                    "Redis startup expected {wanted:?} but received {found:?}"
                )
            }
            Self::Form { wanted, found } => {
                write!(f, "expected {wanted} from Redis but received {found}")
            }
            Self::Broken { at } => write!(f, "invalid Redis reply at byte {at}"),
            Self::Room { need, spare } => {
                write!(f, "{need} bytes for Redis do not fit into {spare}")
            }
            Self::Words { told, written } => {
                write!(f, "declared {told} Redis words but wrote {written}")
            }
            Self::Ttl(ttl) => write!(
                f,
                "use a positive whole number of milliseconds instead of {ttl:?}"
            ),
        }
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        use dope::{Away, Unsure};
        match self {
            Self::Unknown { .. } | Self::Apart(_) => Some(&Unsure),
            _ if self.is_unavailable() => Some(&Away),
            _ => None,
        }
    }
}
