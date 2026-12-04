use crate::{
    api::{self, task::lease},
    port::{
        Instance, Port,
        ready::{
            self,
            entries::Listed,
            targets::{Candidate, Finalizing, Generation, Route, Transaction},
        },
        replies,
        sessions::peers::{Kind, Lifecycle, Ready, Sync},
    },
};
use cartel_core::reply::order;
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::base::{cell::region, num::bounded};
use std::{convert::Infallible, mem::MaybeUninit};

pub(crate) trait Start<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p, R: Route<'d, ID>>:
    lease::Target<'d, ID>
{
    type Step;
    type Rejected;
    const BEGIN: bool;
    fn prepare(selected: &R::Selected<'p, P>) -> Result<Self::Step, Self::Rejected>;
    fn discard<I: Instance<Policy = P>>(
        error: Self::Rejected,
        selected: R::Selected<'p, P>,
        port: &'p Port<'d, I, ID>,
        rest: &mut Option<impl Iterator<Item = R::Selected<'p, P>>>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<R::Selected<'p, P>>;
    fn commit<I: Instance<Policy = P>>(
        origin: R,
        selected: R::Selected<'p, P>,
        step: Self::Step,
        port: &Port<'d, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        change: Option<Sync>,
        batch: replies::Batch,
        depth: order::Depth,
        output: &mut MaybeUninit<Self>,
    );
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p, R: Route<'d, ID>> Start<'p, 'd, ID, P, R>
    for conn::Id<'d, KeyTag<ID>>
{
    type Step = ();
    type Rejected = Infallible;
    const BEGIN: bool = false;
    fn prepare(_: &R::Selected<'p, P>) -> Result<(), Infallible> {
        Ok(())
    }
    fn discard<I: Instance<Policy = P>>(
        error: Infallible,
        _: R::Selected<'p, P>,
        _: &'p Port<'d, I, ID>,
        _: &mut Option<impl Iterator<Item = R::Selected<'p, P>>>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Option<R::Selected<'p, P>> {
        match error {}
    }
    fn commit<I: Instance<Policy = P>>(
        _: R,
        selected: R::Selected<'p, P>,
        (): (),
        port: &Port<'d, I, ID>,
        id: Self,
        change: Option<Sync>,
        batch: replies::Batch,
        depth: order::Depth,
        output: &mut MaybeUninit<Self>,
    ) {
        output.write(id);
        selected.ready().commit_sync(&port.shared, change, batch);
        selected.publish(port, depth);
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p> Start<'p, 'd, ID, P, api::Pooled>
    for Transaction<'d, ID>
{
    type Step = Generation;
    type Rejected = ();
    const BEGIN: bool = true;
    fn prepare(selected: &Listed<'p, 'd, ID, P>) -> Result<Self::Step, ()> {
        // SAFETY: Listed retains this exact Shared slot until the synchronous commit.
        unsafe { (*selected.ready.slot.value.get()).sequence }
            .next()
            .ok_or(())
    }
    fn discard<I: Instance<Policy = P>>(
        (): (),
        selected: Listed<'p, 'd, ID, P>,
        port: &'p Port<'d, I, ID>,
        rest: &mut Option<impl Iterator<Item = Listed<'p, 'd, ID, P>>>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Listed<'p, 'd, ID, P>> {
        use ready::raw::Order as _;
        let Listed { ready, index, rank } = selected;
        let id = ready.connection();
        ready.slot.phase.set(Some(Lifecycle::Ready {
            access: Kind::Draining,
            receiving: false,
        }));
        unsafe { port.shared.index.order.remove(index, rank) };
        if ready.slot.is_settled() && port.lane(id.lane()).depth(token).get() == 0 {
            port.shared.reconnect(id, crate::Error::Closed);
        }
        match rest {
            Some(cursor) => cursor.next(),
            None => port.shared.pick(),
        }
    }
    fn commit<I: Instance<Policy = P>>(
        _: api::Pooled,
        selected: Listed<'p, 'd, ID, P>,
        epoch: Generation,
        port: &Port<'d, I, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        change: Option<Sync>,
        batch: replies::Batch,
        _: order::Depth,
        output: &mut MaybeUninit<Self>,
    ) {
        let core = &port.shared;
        use ready::raw::Order as _;
        let Listed { ready, index, rank } = selected;
        unsafe { (*ready.slot.value.get()).generation = epoch };
        ready.slot.phase.set(Some(Lifecycle::Ready {
            access: Kind::Reserved,
            receiving: false,
        }));
        unsafe { core.index.order.remove(index, rank) };
        let blockers = &core.index.blockers;
        blockers.set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() + 1) });
        output.write(Self {
            conn,
            generation: epoch,
        });
        ready.commit_sync(core, change, batch);
        ready.wake();
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p> Start<'p, 'd, ID, P, Transaction<'d, ID>>
    for Finalizing<'d, ID>
{
    type Step = ();
    type Rejected = Infallible;
    const BEGIN: bool = false;
    fn prepare(_: &Ready<'p, 'd, ID, Generation>) -> Result<(), Infallible> {
        Ok(())
    }
    fn discard<I: Instance<Policy = P>>(
        error: Infallible,
        _: Ready<'p, 'd, ID, Generation>,
        _: &'p Port<'d, I, ID>,
        _: &mut Option<impl Iterator<Item = Ready<'p, 'd, ID, Generation>>>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Ready<'p, 'd, ID, Generation>> {
        match error {}
    }
    fn commit<I: Instance<Policy = P>>(
        origin: Transaction<'d, ID>,
        ready: Ready<'p, 'd, ID, Generation>,
        (): (),
        port: &Port<'d, I, ID>,
        _: conn::Id<'d, KeyTag<ID>>,
        change: Option<Sync>,
        batch: replies::Batch,
        _: order::Depth,
        output: &mut MaybeUninit<Self>,
    ) {
        let core = &port.shared;
        ready.slot.phase.set(Some(Lifecycle::Ready {
            access: Kind::Finalizing,
            receiving: false,
        }));
        let blockers = &core.index.blockers;
        blockers.set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() - 1) });
        output.write(Finalizing(origin));
        ready.commit_sync(core, change, batch);
        ready.wake();
    }
}
