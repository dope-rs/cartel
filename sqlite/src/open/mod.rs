mod error;
pub mod journal;

use crate::{api, catalogs, conn, runtime};
use dope_core::executor::boot;
use std::pin::Pin;

pub use error::Error;

/// Owns cleanup errors delivered after an installation releases its native resources.
#[derive(Debug, Default)]
pub struct Completion {
    pub(crate) errors: Option<(crate::Error, Option<crate::Error>)>,
}

impl Completion {
    pub const fn new() -> Self {
        Self { errors: None }
    }

    /// Takes every retained error in observation order, allowing this sink to be reused.
    pub fn take(&mut self) -> Result<(), (crate::Error, Option<crate::Error>)> {
        match self.errors.take() {
            None => Ok(()),
            Some(errors) => Err(errors),
        }
    }

    pub(crate) fn admit(&mut self) -> Result<&mut Self, Error> {
        if self.errors.is_some() {
            return Err(Error::Unobserved);
        }
        Ok(self)
    }
}

impl<'d, I: catalogs::Catalog> runtime::local::State<'d, I> {
    /// Delivers retained cleanup errors to `report` after this installation is dropped.
    pub fn install<'local>(
        self: Pin<&'local Self>,
        report: &'local mut Completion,
    ) -> impl boot::Root<'d, Output = Result<conn::Installed<'local, 'd, I>, Error>> + use<'local, 'd, I>
    {
        api::Open::new(self, report)
    }
}
