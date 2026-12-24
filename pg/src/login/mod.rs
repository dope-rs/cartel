use dope_sys::kernel;
use dope_tls::aws_lc_rs::error;
use o3::proof::outcome;
use std::fmt;

mod bind;
mod keys;
mod known;
pub(crate) mod prep;
mod proof;
mod scram;
mod start;
mod state;

pub(crate) use bind::Bind;
pub(crate) use keys::{Keys, Round};
pub(crate) use known::Known;
pub(crate) use proof::Proof;
pub(crate) use start::{Start, Step};
pub(crate) use state::State;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Part {
    Offers,
    Name,
    Nonce,
    Prefix,
    Suffix,
    Salt,
    Count,
    Extra,
    Length,
    Sign,
    Reason,
    Final,
}

impl fmt::Display for Part {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Offers => "its list of mechanisms has no end",
            Self::Name => "a mechanism has no name that SASL allows",
            Self::Nonce => "its first message has no nonce",
            Self::Prefix => "its nonce does not begin with ours",
            Self::Suffix => "it adds nothing to our nonce",
            Self::Salt => "its salt is no Base64",
            Self::Count => "its iteration count is no number",
            Self::Extra => "it sends an attribute that must not stand there",
            Self::Length => "its first message is longer than 1,024 bytes",
            Self::Sign => "its signature is no Base64 of 32 bytes",
            Self::Reason => "it refuses with a reason that SCRAM does not know",
            Self::Final => "its last message has neither a signature nor a reason",
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    Method,
    Binding,
    Leaf,
    Refused(&'static str),
    Signer,
    Rounds(u32),
    Broken(Part),
    Order,
    Crypto(error::Unspecified),
    Random(kernel::Error),
    Room { need: usize, spare: usize },
}

impl From<outcome::Dearth<usize, usize>> for Fault {
    fn from(short: outcome::Dearth<usize, usize>) -> Self {
        let outcome::Dearth { need, spare } = short;
        Self::Room { need, spare }
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Method => f.write_str("enable SCRAM-SHA-256 on the PostgreSQL server"),
            Self::Binding => f.write_str(
                "channel_binding=require needs TLS and a server that offers SCRAM-SHA-256-PLUS",
            ),
            Self::Leaf => f.write_str(
                "the certificate of the server names no hash that a login can be bound to, channel_binding=disable goes without",
            ),
            Self::Refused(reason @ "invalid-proof") => write!(
                f,
                "PostgreSQL rejected SCRAM ({reason}), check the password"
            ),
            Self::Refused(reason) => write!(f, "PostgreSQL rejected SCRAM ({reason})"),
            Self::Signer => {
                f.write_str("wrong SCRAM signature, the server does not know the password")
            }
            Self::Rounds(n) => write!(
                f,
                "set SCRAM iterations to 4096 through 100000, received {n}"
            ),
            Self::Broken(part) => write!(f, "the server breaks SCRAM: {part}"),
            Self::Order => f.write_str("unexpected SCRAM step"),
            Self::Crypto(cause) => write!(f, "SCRAM key setup failed with {cause}"),
            Self::Random(cause) => write!(f, "the kernel gives no randomness for SCRAM: {cause}"),
            Self::Room { need, spare } => {
                write!(f, "SCRAM needs {need} bytes with {spare} available")
            }
        }
    }
}
