use crate::{
    api::{self, task::lease, traits::Sealed},
    port::{
        ready::{self, queue},
        sessions::{
            Shared,
            peers::{Kind, Ready},
        },
    },
};
use cartel_core::reply::order;
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use std::{iter, marker::PhantomData, num};

pub trait Candidate<'p, 'd: 'p, const ID: u8, P: ready::Policy>: Sized {
    type State;
    fn ready(&self) -> Ready<'p, 'd, ID, Self::State>;
    fn remaining(self) -> impl Iterator<Item = Self> {
        iter::empty()
    }
    fn publish(self, ready: Ready<'p, 'd, ID, Self::State>, depth: order::Depth);
}

pub trait Route<'d, const ID: u8>: Sealed + Copy {
    type Selected<'p, P: ready::Policy + 'p>: Candidate<'p, 'd, ID, P>
    where
        'd: 'p;
    type Pinned: Route<'d, ID> + lease::Target<'d, ID>;
    const POOLED: bool;
    fn select<'p, P: ready::Policy>(
        self,
        core: &'p Shared<'d, ID, P>,
    ) -> Result<Option<Self::Selected<'p, P>>, api::Target<'d, ID>>;
    fn pin(self, selected: conn::Id<'d, KeyTag<ID>>) -> Self::Pinned;
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy> Candidate<'p, 'd, ID, P>
    for Ready<'p, 'd, ID, Generation>
{
    type State = Generation;
    fn ready(&self) -> Self {
        Ready {
            slot: self.slot,
            proof: PhantomData,
        }
    }
    fn publish(self, _: Self, _: order::Depth) {
        self.wake();
    }
}

impl<'d, const ID: u8> Route<'d, ID> for api::Pooled {
    type Selected<'p, P: ready::Policy + 'p>
        = queue::Listed<'p, 'd, ID, P>
    where
        'd: 'p;
    type Pinned = conn::Id<'d, KeyTag<ID>>;
    const POOLED: bool = true;
    fn select<'p, P: ready::Policy>(
        self,
        core: &'p Shared<'d, ID, P>,
    ) -> Result<Option<Self::Selected<'p, P>>, api::Target<'d, ID>> {
        Ok(queue::Listed::first(&core.index))
    }
    fn pin(self, selected: Self::Pinned) -> Self::Pinned {
        selected
    }
}

impl<'d, const ID: u8> Route<'d, ID> for conn::Id<'d, KeyTag<ID>> {
    type Selected<'p, P: ready::Policy + 'p>
        = queue::Listed<'p, 'd, ID, P>
    where
        'd: 'p;
    type Pinned = Self;
    const POOLED: bool = false;
    fn select<'p, P: ready::Policy>(
        self,
        core: &'p Shared<'d, ID, P>,
    ) -> Result<Option<Self::Selected<'p, P>>, api::Target<'d, ID>> {
        let error = api::Target::new(self);
        let entry = queue::Entry::lookup(core, self.index().into()).ok_or(error)?;
        let Some((Kind::Shared, recv)) = entry.slot().access(self) else {
            return Err(error);
        };
        Ok((!recv).then_some(queue::Listed(entry.0)))
    }
    fn pin(self, _: Self) -> Self {
        self
    }
}

impl<'d, const ID: u8> Route<'d, ID> for Transaction<'d, ID> {
    type Selected<'p, P: ready::Policy + 'p>
        = Ready<'p, 'd, ID, Generation>
    where
        'd: 'p;
    type Pinned = Self;
    const POOLED: bool = false;
    fn select<'p, P: ready::Policy>(
        self,
        core: &'p Shared<'d, ID, P>,
    ) -> Result<Option<Self::Selected<'p, P>>, api::Target<'d, ID>> {
        let error = api::Target::from(self);
        let slot = core.slot(self.conn.lane()).ok_or(error)?;
        let recv = slot.held(self).ok_or(error)?;
        Ok((!recv).then_some(Ready {
            slot,
            proof: PhantomData,
        }))
    }
    fn pin(self, _: conn::Id<'d, KeyTag<ID>>) -> Self {
        self
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Sequence(pub(in crate::port) u64);

impl Sequence {
    pub(crate) const INITIAL: Self = Self(0);

    pub(in crate::port) const fn next(self) -> Option<Generation> {
        match num::NonZero::<u64>::new(self.0.wrapping_add(1)) {
            Some(next) => Some(Generation(next)),
            None => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Generation(pub(in crate::port) num::NonZero<u64>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Transaction<'d, const ID: u8> {
    pub(crate) conn: conn::Id<'d, KeyTag<ID>>,
    pub(crate) generation: Generation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct Finalizing<'d, const ID: u8>(pub(crate) Transaction<'d, ID>);
