use crate::port::{Instance, Port, pool::access};
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use std::mem::ManuallyDrop;

pub trait Target<'d, const ID: u8>: Copy {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>>;
    fn abort<I: Instance>(self, port: &Port<'d, I, ID>, cause: crate::Error);
}

impl<'d, const ID: u8> Target<'d, ID> for conn::Id<'d, KeyTag<ID>> {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>> {
        self
    }

    fn abort<I: Instance>(self, port: &Port<'d, I, ID>, cause: crate::Error) {
        port.shared.reconnect(self, cause);
    }
}

impl<'d, const ID: u8> Target<'d, ID> for access::Transaction<'d, ID> {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>> {
        self.conn
    }

    fn abort<I: Instance>(self, port: &Port<'d, I, ID>, cause: crate::Error) {
        port.shared
            .abort_transaction::<false>(self.conn, self.generation, &cause);
    }
}

impl<'d, const ID: u8> Target<'d, ID> for access::Finalizing<'d, ID> {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>> {
        self.0.conn
    }

    fn abort<I: Instance>(self, port: &Port<'d, I, ID>, cause: crate::Error) {
        port.shared
            .abort_transaction::<true>(self.0.conn, self.0.generation, &cause);
    }
}

pub struct Lease<'app, 'port: 'app, 'd: 'port, I, T, const ID: u8 = 0>
where
    I: Instance<Queries: 'd> + 'd,
    T: Target<'d, ID>,
{
    pub(in crate::api) port: &'port Port<'d, I, ID>,
    pub(in crate::api) bound: dope::core::client::Bound<'app, 'd, &'port Port<'d, I, ID>>,
    target: T,
}

impl<'app, 'port: 'app, 'd: 'port, I, T, const ID: u8> Lease<'app, 'port, 'd, I, T, ID>
where
    I: Instance<Queries: 'd> + 'd,
    T: Target<'d, ID>,
{
    pub(in crate::api) fn new(
        port: &'port Port<'d, I, ID>,
        bound: dope::core::client::Bound<'app, 'd, &'port Port<'d, I, ID>>,
        target: T,
    ) -> Self {
        Self {
            port,
            bound,
            target,
        }
    }

    pub(in crate::api) fn abort(self, error: crate::Error) {
        let this = ManuallyDrop::new(self);
        this.target.abort(this.port, error);
    }

    pub(in crate::api) fn target(&self) -> T {
        self.target
    }

    pub(in crate::api) fn settle(self) -> T {
        ManuallyDrop::new(self).target
    }
}

impl<'app, 'port: 'app, 'd: 'port, I, T, const ID: u8> Drop for Lease<'app, 'port, 'd, I, T, ID>
where
    I: Instance<Queries: 'd> + 'd,
    T: Target<'d, ID>,
{
    fn drop(&mut self) {
        self.target.abort(self.port, crate::Error::Closed);
    }
}
