mod limits;
use crate::common::{env, topology};
use cartel_pg::port::config;
use dope::core::{executor::drive, random::Seed};
pub use limits::Limits;
use std::num::NonZero;
#[derive(Debug)]
pub enum Error {
    Frames(NonZero<usize>),
    Config(config::Error),
    Identifier(cartel_pg::ParseError),
    Topology(topology::Error),
    Environment(env::Error),
    Drive {
        body: Result<(), drive::Error>,
        cleanup: Result<(), drive::Error>,
    },
}
pub(crate) fn try_suffix() -> Result<String, env::Error> {
    let seed = Seed::acquire().map_err(env::Error::Entropy)?;
    let [first, second] = *seed.as_ref();
    Ok(format!("{first:016x}{second:016x}"))
}
