use crate::{api, catalogs, config};
use api::stmt::{self, access};
use std::convert::Infallible;

pub(crate) trait Target<I: catalogs::Catalog>: Sized {
    type Access: access::Access;
    type Error: Into<crate::Error>;
    const PARAMETERS: usize;

    fn access(
        &self,
        work: &api::work::Work,
        config: &config::Config,
    ) -> Result<Self::Access, Self::Error>;
    fn statement<'query>(
        self,
        statements: &'query mut stmt::Storage<I>,
        access: &Self::Access,
    ) -> &'query mut stmt::Prepared<'query>;
}

impl<I, Q> Target<I> for catalogs::Statement<I, Q>
where
    I: catalogs::Catalog + catalogs::HasQuery<Q>,
    Q: catalogs::TypedQuery,
{
    type Access = access::Plain;
    type Error = Infallible;
    const PARAMETERS: usize = Q::ENTRY.parameters;

    fn access(&self, _: &api::work::Work, _: &config::Config) -> Result<Self::Access, Infallible> {
        Ok(access::Plain)
    }

    fn statement<'query>(
        self,
        statements: &'query mut stmt::Storage<I>,
        _: &Self::Access,
    ) -> &'query mut stmt::Prepared<'query> {
        statements.lease(self)
    }
}

impl From<Infallible> for crate::Error {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}
