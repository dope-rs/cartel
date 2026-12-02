//! Fixtures shared by the independently compiled integration tests.

pub mod env;
pub mod external;
pub mod port;
pub mod postgres;
pub mod required;
pub mod topology;
pub mod transaction;
pub mod types;
pub mod wire;

pub fn entry_error<S, I, F, R>(
    error: &dope::core::driver::life::creation::Error<S, I, F, R>,
) -> String
where
    S: dope::core::driver::storage::Build<Error = std::convert::Infallible>,
{
    format!("{:?}", error.cause())
}
