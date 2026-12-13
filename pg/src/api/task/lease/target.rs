use crate::port::{
    Instance, Port,
    ready::{
        queue::Entry,
        targets::{Finalizing, Transaction},
    },
};
use dope::{core::driver::route::KeyTag, manifold::client::conn};

pub trait Target<'d, const ID: u8>: Copy {
    fn abort<const WAKE: bool>(&self, port: &Port<'d, impl Instance, ID>, cause: crate::Error);
}

impl<'d, const ID: u8> Target<'d, ID> for conn::Id<'d, KeyTag<ID>> {
    fn abort<const WAKE: bool>(&self, port: &Port<'d, impl Instance, ID>, cause: crate::Error) {
        port.shared.reconnect::<WAKE>(*self, cause);
    }
}

impl<'d, const ID: u8> Target<'d, ID> for Transaction<'d, ID> {
    fn abort<const WAKE: bool>(&self, port: &Port<'d, impl Instance, ID>, cause: crate::Error) {
        Entry::abort::<false, WAKE>(&port.shared, self, &cause);
    }
}

impl<'d, const ID: u8> Target<'d, ID> for Finalizing<'d, ID> {
    fn abort<const WAKE: bool>(&self, port: &Port<'d, impl Instance, ID>, cause: crate::Error) {
        Entry::abort::<true, WAKE>(&port.shared, &self.0, &cause);
    }
}
