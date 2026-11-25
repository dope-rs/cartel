mod error;
pub mod journal;
pub(crate) mod schema;

use crate::{api, catalogs, conn, runtime};
use dope_runtime::executor::boot;
use std::pin::Pin;

pub use error::Error;
pub use schema::Schema;

/// Owns cleanup errors delivered after an installation releases its native resources.
#[derive(Debug, Default)]
pub struct Completion {
    errors: Option<(crate::Error, Option<crate::Error>)>,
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

    pub(crate) fn complete(&mut self, errors: (crate::Error, Option<crate::Error>)) {
        self.errors = Some(errors);
    }
}

impl<'d, I: catalogs::Catalog> runtime::local::State<'d, I> {
    /// Delivers retained cleanup errors to `report` after this installation is dropped.
    pub fn install<'local>(
        self: Pin<&'local Self>,
        report: &'local mut Completion,
    ) -> impl boot::Root<'d, Output = Result<conn::Installed<'local, 'd, I>, Error>> + use<'local, 'd, I>
    {
        api::Open::new(self, report, schema::Autocommit)
    }

    /// Runs schema initialization and catalog preparation in one IMMEDIATE transaction.
    pub fn install_immediate<'local, F, E>(
        self: Pin<&'local Self>,
        report: &'local mut Completion,
        initialize: F,
    ) -> impl boot::Root<'d, Output = Result<conn::Installed<'local, 'd, I>, E>> + use<'local, 'd, I, F, E>
    where
        F: for<'t> FnOnce(Schema<'t>) -> Result<Schema<'t>, E>,
        E: From<Error>,
    {
        api::Open::new(self, report, schema::Immediate(initialize))
    }
}
