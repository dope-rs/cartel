mod limits;
use crate::common::{env, port::Reply, topology};
use cartel_pg::{port::config, reply};
use dope::core::{driver::Seed, executor::drive};
pub use limits::Limits;
use std::num::NonZero;
#[derive(Debug)]
pub enum Error {
    Frames(NonZero<usize>),
    Config(config::Error),
    Identifier(cartel_pg::ParseError),
    Topology(topology::Error),
    Environment(env::Error),
}

impl From<topology::Error> for Error {
    fn from(error: topology::Error) -> Self {
        Self::Topology(error)
    }
}

#[derive(Debug)]
pub struct Drive {
    pub body: Result<(), Operation>,
    pub cleanup: Result<(), Operation>,
}

#[derive(Debug)]
pub enum Operation {
    Drive(drive::Error),
    Reply(String),
}

impl From<drive::Error> for Operation {
    fn from(error: drive::Error) -> Self {
        Self::Drive(error)
    }
}

impl From<reply::Error<'_>> for Operation {
    fn from(error: reply::Error<'_>) -> Self {
        Self::Reply(format!("{:?}", Reply::from(&error)))
    }
}
pub(crate) fn try_suffix() -> Result<String, env::Error> {
    let seed = Seed::acquire().map_err(env::Error::Entropy)?;
    let [first, second] = *seed.as_ref();
    Ok(format!("{first:016x}{second:016x}"))
}
