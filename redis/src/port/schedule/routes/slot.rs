use std::{mem, ops};

use dope::{core::driver::route, manifold::client::conn};
use o3::depot::queue::indexed::shared;

use crate::port::schedule::routes::Conn;

pub(in crate::port) struct Slot<'a, 'd, const ID: u8>(
    pub(super) shared::Slot<'a, conn::Id<'d, route::KeyTag<ID>>, Conn<'d, ID>, 2>,
);

pub(in crate::port) struct Bound<'a, 'd, const ID: u8> {
    pub(super) slot: Slot<'a, 'd, ID>,
    pub(super) connection: conn::Id<'d, route::KeyTag<ID>>,
}

impl<'d, const ID: u8> Bound<'_, 'd, ID> {
    pub(in crate::port) const fn connection(&self) -> conn::Id<'d, route::KeyTag<ID>> {
        self.connection
    }
}

impl<'a, 'd, const ID: u8> ops::Deref for Bound<'a, 'd, ID> {
    type Target = Slot<'a, 'd, ID>;

    fn deref(&self) -> &Self::Target {
        &self.slot
    }
}

impl<'a, 'd, const ID: u8> Slot<'a, 'd, ID> {
    pub(in crate::port::schedule) fn schedule<const P: usize>(
        &self,
        target: conn::Id<'d, route::KeyTag<ID>>,
    ) {
        if self.0.get::<P>() != Some(target) {
            self.0.push::<P>(target);
        }
    }

    pub(in crate::port::schedule) fn unlink<const P: usize>(
        &self,
        target: conn::Id<'d, route::KeyTag<ID>>,
    ) {
        if self.0.get::<P>() == Some(target) {
            self.0.clear::<P>();
        }
    }
}

impl<'d, const ID: u8> ops::Deref for Slot<'_, 'd, ID> {
    type Target = Conn<'d, ID>;

    fn deref(&self) -> &Self::Target {
        self.0.state()
    }
}

const _: () = {
    assert!(mem::size_of::<Slot<'_, '_, 0>>() == 16);
    assert!(mem::size_of::<Option<Slot<'_, '_, 0>>>() == 16);
};
