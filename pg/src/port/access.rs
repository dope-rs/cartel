use std::num;

use dope::{core::driver::route::KeyTag, manifold::client::conn};

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Sequence(u64);

impl Sequence {
    pub(crate) const INITIAL: Self = Self(0);

    pub(super) const fn next(self) -> Option<Generation> {
        match num::NonZero::<u64>::new(self.0.wrapping_add(1)) {
            Some(next) => Some(Generation(next)),
            None => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Generation(num::NonZero<u64>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Transaction<'d, const ID: u8> {
    pub(crate) conn: conn::Id<'d, KeyTag<ID>>,
    pub(crate) generation: Generation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct Finalizing<'d, const ID: u8>(pub(crate) Transaction<'d, ID>);

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum Kind {
    Shared,
    Reserved,
    Held,
    Finalizing,
    Draining,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum State {
    Shared,
    Reserved(Generation),
    Held(Generation),
    Finalizing(Generation),
    Draining,
}

const _: () = {
    assert!(std::mem::size_of::<Sequence>() == std::mem::size_of::<u64>());
    assert!(std::mem::size_of::<Generation>() == std::mem::size_of::<u64>());
    assert!(
        std::mem::size_of::<Option<Transaction<'static, 0>>>()
            == std::mem::size_of::<Transaction<'static, 0>>()
    );
};
