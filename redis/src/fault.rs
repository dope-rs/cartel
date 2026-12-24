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
    Denied(&'static crate::Error),
    Broken(usize),
    Late,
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

impl From<io::Cause<&crate::Error>> for Fault {
    fn from(cause: io::Cause<&crate::Error>) -> Self {
        match cause {
            io::Cause::Native(code) => desk::Miss::Refused(code).into(),
            io::Cause::Late => Self::Late,
            io::Cause::Protocol(crate::Error::Broken { at }) => Self::Broken(*at),
            io::Cause::Protocol(crate::Error::Fault(fault)) => *fault,
            _ => desk::Miss::Lost.into(),
        }
    }
}

impl From<desk::Miss> for Fault {
    fn from(miss: desk::Miss) -> Self {
        Self::Miss(miss)
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Miss(desk::Miss::Refused(code)) => write!(f, "Redis connection failed: {code}"),
            Self::Miss(desk::Miss::Lost) => f.write_str("Redis connection lost"),
            Self::Miss(desk::Miss::Long) => crate::Error::Long.fmt(f),
            Self::Miss(miss @ desk::Miss::Full) => miss.fmt(f),
            Self::Denied(reason) => reason.fmt(f),
            Self::Broken(at) => write!(f, "invalid Redis reply at byte {at}"),
            Self::Name(cause) => write!(f, "Redis host: {cause}"),
            Self::Tls(cause) => write!(f, "Redis over TLS: {cause}"),
            Self::Late => f.write_str("Redis connection timed out"),
        }
    }
}

const _: () = assert!(size_of::<Fault>() <= 24);
