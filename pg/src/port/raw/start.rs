use crate::{
    api::{self, task::lease},
    port::{
        Instance, Port,
        ready::{
            self,
            targets::{Candidate, Finalizing, Generation, Route, Sequence, Transaction},
        },
        sessions::peers::{Kind, Permit, Ready},
    },
};
use cartel_core::reply::order;
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::base::{cell::region, num::bounded};
use std::{convert::Infallible, mem::MaybeUninit};

type Selected<'p, 'd, const ID: u8, P, R> =
    <<R as Route<'d, ID>>::Selected<'p, P> as Candidate<'p, 'd, ID, P>>::State;

pub(crate) trait Start<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p, R: Route<'d, ID>>:
    lease::Target<'d, ID>
{
    type Rejected;
    const BEGIN: bool;
    fn prepare(
        origin: R,
        ready: &Ready<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
    ) -> Result<Self, Self::Rejected>;
    fn discard<I: Instance<Policy = P>>(
        error: Self::Rejected,
        selected: R::Selected<'p, P>,
        ready: Ready<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
        port: &'p Port<'d, I, ID>,
        rest: &mut Option<impl Iterator<Item = R::Selected<'p, P>>>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<R::Selected<'p, P>>;
    fn commit<I: Instance<Policy = P>>(
        self,
        selected: R::Selected<'p, P>,
        permit: Permit<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
        port: &Port<'d, I, ID>,
        depth: order::Depth,
        output: &mut MaybeUninit<Self>,
    );
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p, R: Route<'d, ID>> Start<'p, 'd, ID, P, R>
    for conn::Id<'d, KeyTag<ID>>
{
    type Rejected = Infallible;
    const BEGIN: bool = false;
    fn prepare(
        _: R,
        ready: &Ready<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
    ) -> Result<Self, Infallible> {
        Ok(ready.connection())
    }
    fn discard<I: Instance<Policy = P>>(
        error: Infallible,
        _: R::Selected<'p, P>,
        _: Ready<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
        _: &'p Port<'d, I, ID>,
        _: &mut Option<impl Iterator<Item = R::Selected<'p, P>>>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Option<R::Selected<'p, P>> {
        match error {}
    }
    fn commit<I: Instance<Policy = P>>(
        self,
        selected: R::Selected<'p, P>,
        permit: Permit<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
        port: &Port<'d, I, ID>,
        depth: order::Depth,
        output: &mut MaybeUninit<Self>,
    ) {
        output.write(self);
        selected.publish(permit.commit(&port.shared), depth);
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p> Start<'p, 'd, ID, P, api::Pooled>
    for Transaction<'d, ID>
{
    type Rejected = ();
    const BEGIN: bool = true;
    fn prepare(_: api::Pooled, ready: &Ready<'p, 'd, ID, Sequence>) -> Result<Self, ()> {
        // SAFETY: Listed retains this exact Shared slot until the synchronous commit.
        let generation = unsafe { (*ready.slot.value.get()).sequence }
            .next()
            .ok_or(())?;
        Ok(Self {
            conn: ready.connection(),
            generation,
        })
    }
    fn discard<I: Instance<Policy = P>>(
        (): (),
        selected: ready::raw::Listed<'p, 'd, ID, P>,
        ready: Ready<'p, 'd, ID, Sequence>,
        port: &'p Port<'d, I, ID>,
        rest: &mut Option<impl Iterator<Item = ready::raw::Listed<'p, 'd, ID, P>>>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<ready::raw::Listed<'p, 'd, ID, P>> {
        let id = ready.connection();
        ready.slot.set_access(Kind::Draining, false);
        selected.detach();
        if ready.slot.is_settled() && port.lane(id.lane()).depth(token).get() == 0 {
            port.shared.reconnect(id, crate::Error::Closed);
        }
        match rest {
            Some(cursor) => cursor.next(),
            None => ready::raw::Listed::first(&port.shared.index),
        }
    }
    fn commit<I: Instance<Policy = P>>(
        self,
        selected: ready::raw::Listed<'p, 'd, ID, P>,
        permit: Permit<'p, 'd, ID, Sequence>,
        port: &Port<'d, I, ID>,
        _: order::Depth,
        output: &mut MaybeUninit<Self>,
    ) {
        let core = &port.shared;
        unsafe { (*permit.ready.slot.value.get()).generation = self.generation };
        permit.ready.slot.set_access(Kind::Reserved, false);
        selected.detach();
        let blockers = &core.index.blockers;
        blockers.set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() + 1) });
        output.write(self);
        permit.commit(core).wake();
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p> Start<'p, 'd, ID, P, Transaction<'d, ID>>
    for Finalizing<'d, ID>
{
    type Rejected = Infallible;
    const BEGIN: bool = false;
    fn prepare(
        origin: Transaction<'d, ID>,
        _: &Ready<'p, 'd, ID, Generation>,
    ) -> Result<Self, Infallible> {
        Ok(Finalizing(origin))
    }
    fn discard<I: Instance<Policy = P>>(
        error: Infallible,
        _: Ready<'p, 'd, ID, Generation>,
        _: Ready<'p, 'd, ID, Generation>,
        _: &'p Port<'d, I, ID>,
        _: &mut Option<impl Iterator<Item = Ready<'p, 'd, ID, Generation>>>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Ready<'p, 'd, ID, Generation>> {
        match error {}
    }
    fn commit<I: Instance<Policy = P>>(
        self,
        _: Ready<'p, 'd, ID, Generation>,
        permit: Permit<'p, 'd, ID, Generation>,
        port: &Port<'d, I, ID>,
        _: order::Depth,
        output: &mut MaybeUninit<Self>,
    ) {
        let core = &port.shared;
        permit.ready.slot.set_access(Kind::Finalizing, false);
        let blockers = &core.index.blockers;
        blockers.set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() - 1) });
        output.write(self);
        permit.commit(core).wake();
    }
}
