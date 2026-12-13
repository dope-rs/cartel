use dope_core::executor::{drive, session};
use o3::mem::{self, slot};

mod error;
pub mod journal;

pub use error::Error;

#[derive(Debug)]
pub enum RunError<R> {
    Boot(drive::Error),
    Install(Error),
    Session(session::Error<R>),
}

type Cleanup = (crate::Error, Option<crate::Error>);
type Primary<'a> = slot::Vacant<'a, crate::Error, (), slot::Tagged>;

/// Owns undelivered installation failures and native cleanup errors.
#[derive(Debug)]
pub struct Completion {
    primary: mem::raw::Storage<crate::Error>,
    cleanup: Option<Cleanup>,
}

#[derive(Debug)]
pub enum Failure {
    /// Installation was cancelled before its primary error could be returned.
    Interrupted {
        cause: crate::Error,
        cleanup: Option<Cleanup>,
    },
    /// Native cleanup failures in observation order.
    Cleanup(crate::Error, Option<crate::Error>),
}

impl Default for Completion {
    fn default() -> Self {
        Self::new()
    }
}

impl Completion {
    pub const fn new() -> Self {
        Self {
            primary: mem::raw::Storage::new(()),
            cleanup: None,
        }
    }

    /// Takes every undelivered error and makes this completion available again.
    pub fn take(&mut self) -> Result<(), Failure> {
        match (self.primary.occupied(), self.cleanup.take()) {
            (Some(slot), cleanup) => Err(Failure::Interrupted {
                cause: slot.take().0,
                cleanup,
            }),
            (None, Some((first, second))) => Err(Failure::Cleanup(first, second)),
            (None, None) => Ok(()),
        }
    }

    pub(crate) fn admit(&mut self) -> Result<(Primary<'_>, &mut Option<Cleanup>), Error> {
        match (self.primary.vacant(), &mut self.cleanup) {
            (Some(slot), cleanup @ None) => Ok((slot, cleanup)),
            _ => Err(Error::Unobserved),
        }
    }
}
