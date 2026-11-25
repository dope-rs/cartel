//! Fixtures shared by the independently compiled integration tests.

pub mod counted;
pub mod env;
pub mod external;
pub mod port;
pub mod postgres;
pub mod required;
pub mod topology;
pub mod transaction;
pub mod types;
pub mod wire;


pub fn entry_error<O>(
    error: dope_test::scope::Error<'_, O>,
) -> String {
    format!("{:?}", error.cause())
}
