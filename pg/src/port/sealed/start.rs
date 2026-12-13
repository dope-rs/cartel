use crate::{
    api::{self, task::lease},
    port::{
        Instance, Port,
        ready::{
            self,
            queue::Listed,
            targets::{Candidate, Finalizing, Generation, Route, Sequence, Transaction},
        },
        sessions::peers::{Kind, Permit, Ready},
    },
};
use cartel_core::reply::order;
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use std::convert::Infallible;

type Selected<'p, 'd, const ID: u8, P, R> =
    <<R as Route<'d, ID>>::Selected<'p, P> as Candidate<'p, 'd, ID, P>>::State;

pub(crate) trait Start<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p, R: Route<'d, ID>>:
    lease::Target<'d, ID>
{
    type Rejected;
    const BEGIN: bool;
    fn prepare(
        origin: R,
        id: conn::Id<'d, KeyTag<ID>>,
        ready: &Ready<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
    ) -> Result<Self, Self::Rejected>;
    fn discard<I: Instance<Policy = P>>(
        error: Self::Rejected,
        selected: R::Selected<'p, P>,
        ready: Ready<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
        port: &'p Port<'d, I, ID>,
        rest: &mut Option<impl Iterator<Item = R::Selected<'p, P>>>,
    ) -> Option<R::Selected<'p, P>>;
    fn commit<I: Instance<Policy = P>>(
        self,
        selected: R::Selected<'p, P>,
        permit: Permit<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
        port: &Port<'d, I, ID>,
        depth: order::Depth,
    );
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p, R: Route<'d, ID>> Start<'p, 'd, ID, P, R>
    for conn::Id<'d, KeyTag<ID>>
{
    type Rejected = Infallible;
    const BEGIN: bool = false;
    fn prepare(
        _: R,
        id: Self,
        _: &Ready<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
    ) -> Result<Self, Infallible> {
        Ok(id)
    }
    fn discard<I: Instance<Policy = P>>(
        error: Infallible,
        _: R::Selected<'p, P>,
        _: Ready<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
        _: &'p Port<'d, I, ID>,
        _: &mut Option<impl Iterator<Item = R::Selected<'p, P>>>,
    ) -> Option<R::Selected<'p, P>> {
        match error {}
    }
    fn commit<I: Instance<Policy = P>>(
        self,
        selected: R::Selected<'p, P>,
        permit: Permit<'p, 'd, ID, Selected<'p, 'd, ID, P, R>>,
        port: &Port<'d, I, ID>,
        depth: order::Depth,
    ) {
        selected.publish(permit.commit(&port.shared), depth);
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p> Start<'p, 'd, ID, P, api::Pooled>
    for Transaction<'d, ID>
{
    type Rejected = conn::Id<'d, KeyTag<ID>>;
    const BEGIN: bool = true;
    fn prepare(
        _: api::Pooled,
        conn: conn::Id<'d, KeyTag<ID>>,
        ready: &Ready<'p, 'd, ID, Sequence>,
    ) -> Result<Self, Self::Rejected> {
        Ok(Self {
            generation: ready.slot.sequence.get().next().ok_or(conn)?,
            conn,
        })
    }
    fn discard<I: Instance<Policy = P>>(
        id: Self::Rejected,
        selected: Listed<'p, 'd, ID, P>,
        ready: Ready<'p, 'd, ID, Sequence>,
        port: &'p Port<'d, I, ID>,
        rest: &mut Option<impl Iterator<Item = Listed<'p, 'd, ID, P>>>,
    ) -> Option<Listed<'p, 'd, ID, P>> {
        ready.slot.set_access(Kind::Draining, false);
        selected.detach();
        if ready.slot.is_settled() {
            port.shared.reconnect::<true>(id, crate::Error::Closed);
        }
        match rest {
            Some(cursor) => cursor.next(),
            None => Listed::first(&port.shared.index),
        }
    }
    fn commit<I: Instance<Policy = P>>(
        self,
        selected: Listed<'p, 'd, ID, P>,
        permit: Permit<'p, 'd, ID, Sequence>,
        port: &Port<'d, I, ID>,
        _: order::Depth,
    ) {
        permit
            .ready
            .slot
            .sequence
            .set(Sequence(self.generation.0.get()));
        selected.reserve(&permit.ready);
        permit.commit(&port.shared).wake();
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p> Start<'p, 'd, ID, P, Transaction<'d, ID>>
    for Finalizing<'d, ID>
{
    type Rejected = Infallible;
    const BEGIN: bool = false;
    fn prepare(
        origin: Transaction<'d, ID>,
        _: conn::Id<'d, KeyTag<ID>>,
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
    ) -> Option<Ready<'p, 'd, ID, Generation>> {
        match error {}
    }
    fn commit<I: Instance<Policy = P>>(
        self,
        held: Ready<'p, 'd, ID, Generation>,
        permit: Permit<'p, 'd, ID, Generation>,
        port: &Port<'d, I, ID>,
        _: order::Depth,
    ) {
        let core = &port.shared;
        core.index.finalize(held);
        permit.commit(core).wake();
    }
}
