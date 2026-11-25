use crate::api;
use crate::port::{Instance, pool::access, runtime::Shared};
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use std::mem::ManuallyDrop;

pub(crate) trait Target<'d, const ID: u8>: Copy {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>>;
    fn abort<P: crate::port::ready::Policy>(self, shared: &Shared<'d, ID, P>, cause: crate::Error);
}

impl<'d, const ID: u8> Target<'d, ID> for conn::Id<'d, KeyTag<ID>> {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>> {
        self
    }

    fn abort<P: crate::port::ready::Policy>(self, shared: &Shared<'d, ID, P>, cause: crate::Error) {
        shared.reconnect(self, cause);
    }
}

impl<'d, const ID: u8> Target<'d, ID> for access::Transaction<'d, ID> {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>> {
        self.conn
    }

    fn abort<P: crate::port::ready::Policy>(self, shared: &Shared<'d, ID, P>, cause: crate::Error) {
        shared.abort_transaction::<false>(self.conn, self.generation, &cause);
    }
}

impl<'d, const ID: u8> Target<'d, ID> for access::Finalization<'d, ID> {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>> {
        self.id().conn
    }

    fn abort<P: crate::port::ready::Policy>(self, shared: &Shared<'d, ID, P>, cause: crate::Error) {
        if let Self::Pending(id) = self {
            shared.abort_transaction::<true>(id.conn, id.generation, &cause);
        }
    }
}

pub(in crate::api) struct Lease<
    'app, 'port: 'app, 'd: 'port, B: ?Sized, I, T, const ID: u8 = 0,
> where
    I: Instance<Queries: 'd> + 'd,
    T: Target<'d, ID>,
{
    client: api::Context<'app, 'port, 'd, B, I, ID>,
    target: T,
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I, T, const ID: u8>
    Lease<'app, 'port, 'd, B, I, T, ID>
where
    I: Instance<Queries: 'd> + 'd,
    T: Target<'d, ID>,
{
    pub(in crate::api) fn new(
        client: api::Context<'app, 'port, 'd, B, I, ID>,
        target: T,
    ) -> Self {
        Self { client, target }
    }

    pub(in crate::api) fn abort(self, error: crate::Error) {
        let this = ManuallyDrop::new(self);
        this.target.abort(&this.client.port.shared, error);
    }

    pub(in crate::api) fn client(
        &self,
    ) -> api::Context<'app, 'port, 'd, B, I, ID> {
        self.client
    }

    pub(in crate::api) fn reborrow<'short>(
        &'short self,
    ) -> api::Context<'short, 'port, 'd, B, I, ID>
    where
        'app: 'short,
    {
        self.client.reborrow()
    }

    pub(in crate::api) fn target(&self) -> T {
        self.target
    }

    pub(in crate::api) fn retarget<U>(
        self,
        target: U,
    ) -> Result<Lease<'app, 'port, 'd, B, I, U, ID>, crate::Error>
    where
        U: Target<'d, ID>,
    {
        if self.target.connection() != target.connection() {
            return Err(crate::Error::Closed);
        }
        let this = ManuallyDrop::new(self);
        Ok(Lease::new(this.client, target))
    }

    pub(in crate::api) fn settle(self) -> T {
        ManuallyDrop::new(self).target
    }
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I, T, const ID: u8> Drop
    for Lease<'app, 'port, 'd, B, I, T, ID>
where
    I: Instance<Queries: 'd> + 'd,
    T: Target<'d, ID>,
{
    fn drop(&mut self) {
        self.target.abort(&self.client.port.shared, crate::Error::Closed);
    }
}
