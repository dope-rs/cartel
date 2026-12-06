mod limits;
use crate::common::{env, port::Reply, topology};
use cartel_pg::{api::results::owned, port::config, reply};
use dope::core::{driver::Seed, executor::drive};
pub use limits::Limits;
use std::num::NonZero;
#[derive(Debug)]
pub enum Error {
    Frames(NonZero<usize>),
    Config(config::Error),
    Identifier(cartel_pg::ParseError),
    Environment(env::Error),
    Session(topology::Failure),
    Body(Operation, Option<Box<Operation>>),
    Cleanup(Operation),
}

impl From<env::Error> for Error {
    fn from(error: env::Error) -> Self {
        Self::Environment(error)
    }
}

#[derive(Debug)]
pub enum Operation {
    Drive(drive::Error),
    Reply(String),
    Decode(cartel_pg::Error),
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

impl From<owned::Error<'_>> for Operation {
    fn from(error: owned::Error<'_>) -> Self {
        match error {
            owned::Error::Query(error) => Self::from(error),
            owned::Error::Decode(error) => Self::Decode(error),
        }
    }
}

pub(crate) fn try_suffix() -> Result<String, env::Error> {
    let seed = Seed::acquire().map_err(env::Error::Entropy)?;
    let [first, second] = *seed.as_ref();
    Ok(format!("{first:016x}{second:016x}"))
}
