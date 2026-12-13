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
    Driver(cartel_pg::Error),
    Server { code: [u8; 5], diagnostic: String },
    Reply(String),
    Decode(cartel_pg::Error),
}

impl From<drive::Error> for Operation {
    fn from(error: drive::Error) -> Self {
        Self::Drive(error)
    }
}

impl<const ID: u8> From<reply::Error<'_, ID>> for Operation {
    fn from(error: reply::Error<'_, ID>) -> Self {
        match error {
            reply::Error::Driver(error) => Self::Driver(error),
            reply::Error::Decode(error) => Self::Decode(error),
            reply::Error::Server(server) => {
                let fields = server.primary();
                let Ok(code) = fields.code.as_str().as_bytes().try_into() else {
                    unreachable!("sqlstate");
                };
                Self::Server {
                    code,
                    diagnostic: format!("{fields:?}"),
                }
            }
            _ => Self::Reply(format!("{:?}", Reply::from(&error))),
        }
    }
}

pub(crate) fn try_name(prefix: &str) -> Result<String, env::Error> {
    let seed = Seed::acquire().map_err(env::Error::Entropy)?;
    let [first, second] = *seed.as_ref();
    Ok(format!("{prefix}{first:016x}{second:016x}"))
}
