use dope_manifold::{
    desk,
    io::{self, layer},
};
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    Miss(desk::Miss),
    Name(dope_dns::Fault),
    Tls(layer::Fault),
    Late,
    Many,
    Undone,
    Broken(&'static str),
    /// what the server said when it refused the connection, or ended it
    Denied(&'static crate::Error),
}

impl From<layer::Fault> for Fault {
    fn from(cause: layer::Fault) -> Self {
        Self::Tls(cause)
    }
}

impl From<dope_dns::Fault> for Fault {
    fn from(cause: dope_dns::Fault) -> Self {
        Self::Name(cause)
    }
}

impl From<desk::Miss> for Fault {
    fn from(miss: desk::Miss) -> Self {
        Self::Miss(miss)
    }
}

impl From<io::Cause<&crate::Error>> for Fault {
    fn from(cause: io::Cause<&crate::Error>) -> Self {
        match cause {
            io::Cause::Native(code) => desk::Miss::Refused(code).into(),
            io::Cause::Late => Self::Late,
            io::Cause::Protocol(crate::Error::Fault(fault)) => *fault,
            io::Cause::Protocol(crate::Error::Broken(why)) => Self::Broken(why),
            io::Cause::Protocol(_) => Self::Broken("unexpected message"),
            io::Cause::Full => Self::Broken("a message that never ends"),
            _ => desk::Miss::Lost.into(),
        }
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Miss(desk::Miss::Refused(code)) => {
                write!(f, "PostgreSQL connection failed: {code}")
            }
            Self::Miss(desk::Miss::Lost) => f.write_str("PostgreSQL connection lost"),
            Self::Miss(desk::Miss::Long) => crate::Error::Long.fmt(f),
            Self::Miss(miss @ desk::Miss::Full) => miss.fmt(f),
            Self::Name(cause) => write!(f, "PostgreSQL host: {cause}"),
            Self::Tls(cause) => write!(f, "PostgreSQL over TLS: {cause}"),
            Self::Late => f.write_str("PostgreSQL connection timed out"),
            Self::Many => crate::Error::Many.fmt(f),
            Self::Undone => crate::Error::Aborted.fmt(f),
            Self::Broken(why) => crate::Error::Broken(why).fmt(f),
            Self::Denied(cause) => cause.fmt(f),
        }
    }
}

const _: () = assert!(size_of::<Fault>() <= 24);
