use crate::api::Client;
use crate::port::{
    Instance, Port,
    ready::{
        self,
        targets::{Finalizing, Transaction},
    },
};
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use std::mem::ManuallyDrop;

pub trait Target<'d, const ID: u8>: Copy {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>>;
    fn abort<const WAKE: bool>(&self, port: &Port<'d, impl Instance, ID>, cause: crate::Error);
}

impl<'d, const ID: u8> Target<'d, ID> for conn::Id<'d, KeyTag<ID>> {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>> {
        self
    }

    fn abort<const WAKE: bool>(&self, port: &Port<'d, impl Instance, ID>, cause: crate::Error) {
        port.shared.reconnect::<WAKE>(*self, cause);
    }
}

impl<'d, const ID: u8> Target<'d, ID> for Transaction<'d, ID> {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>> {
        self.conn
    }

    fn abort<const WAKE: bool>(&self, port: &Port<'d, impl Instance, ID>, cause: crate::Error) {
        ready::raw::Entry::abort::<false, WAKE>(&port.shared, self, &cause);
    }
}

impl<'d, const ID: u8> Target<'d, ID> for Finalizing<'d, ID> {
    fn connection(self) -> conn::Id<'d, KeyTag<ID>> {
        self.0.conn
    }

    fn abort<const WAKE: bool>(&self, port: &Port<'d, impl Instance, ID>, cause: crate::Error) {
        ready::raw::Entry::abort::<true, WAKE>(&port.shared, &self.0, &cause);
    }
}

pub struct Lease<'app, 'port: 'app, 'd: 'port, I, T, const ID: u8 = 0>
where
    I: Instance<Queries: 'd>,
    T: Target<'d, ID>,
{
    pub(in crate::api) client: Client<'app, 'port, 'd, I, ID, T>,
}

impl<'app, 'port, 'd, I, T, const ID: u8> Lease<'app, 'port, 'd, I, T, ID>
where
    I: Instance<Queries: 'd>,
    T: Target<'d, ID>,
{
    pub(in crate::api) fn settle(self) -> T {
        ManuallyDrop::new(self).client.target
    }
}

impl<'d, I, T, const ID: u8> Drop for Lease<'_, '_, 'd, I, T, ID>
where
    I: Instance<Queries: 'd>,
    T: Target<'d, ID>,
{
    fn drop(&mut self) {
        self.client
            .target
            .abort::<true>(self.client.port, crate::Error::Closed);
    }
}
