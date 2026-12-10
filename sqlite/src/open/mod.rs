use dope_core::executor::{drive, session};

mod error;
pub mod journal;

pub use error::Error;

#[derive(Debug)]
pub enum RunError<R, E> {
    Scope(E),
    Boot(drive::Error),
    Install(Error),
    Session(session::Error<R>),
}

/// Owns undelivered installation failures and native cleanup errors.
#[derive(Debug, Default)]
pub struct Completion {
    pub(crate) failure: Option<Failure>,
}

#[derive(Debug)]
pub enum Failure {
    /// Installation was cancelled before its primary error could be returned.
    Interrupted {
        cause: crate::Error,
        cleanup: Option<(crate::Error, Option<crate::Error>)>,
    },
    /// Native cleanup failures in observation order.
    Cleanup(crate::Error, Option<crate::Error>),
}

impl Completion {
    pub const fn new() -> Self {
        Self { failure: None }
    }

    /// Takes every undelivered error and makes this completion available again.
    pub fn take(&mut self) -> Result<(), Failure> {
        match self.failure.take() {
            None => Ok(()),
            Some(failure) => Err(failure),
        }
    }

    pub(crate) fn admit(&mut self) -> Result<&mut Self, Error> {
        if self.failure.is_some() {
            return Err(Error::Unobserved);
        }
        Ok(self)
    }
}
