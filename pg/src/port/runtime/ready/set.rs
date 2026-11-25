use crate::{api, api::task::lease::Target as _};
use dope::core::driver::route;
use dope::manifold::client::conn;
use dope_fiber::{context, wait};
use std::pin;

use crate::port::{self, pool::slot};
use crate::protocol::runtime::{Shared, ready};
use o3::base::cell::region;
use ready::{Policy, storage, storage::Order};

pub(crate) enum Source<'a, 'd, const ID: u8, P: Policy> {
    Shared(storage::Listed<'a, 'd, ID, P>),
    Exclusive(slot::Ready<'a, 'd, ID>),
}

pub(crate) trait Grant<'a, 'd, const ID: u8, P: Policy>: Sized {
    type Target: api::task::lease::Target<'d, ID>;
    const TRANSACTION: bool;
    fn select(
        source: Source<'a, 'd, ID, P>,
        remaining: &mut Option<storage::Remaining<'a, 'd, ID, P>>,
        port: &port::Port<'d, impl port::Instance<Policy = P>, ID>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Option<(Source<'a, 'd, ID, P>, Self)>;

    fn rejected(self, source: Source<'a, 'd, ID, P>) -> Source<'a, 'd, ID, P> {
        source
    }

    fn commit(self, connection: conn::Id<'d, route::KeyTag<ID>>) -> Self::Target;
}

impl<'a, 'd, const ID: u8, P: Policy> Grant<'a, 'd, ID, P> for () {
    type Target = conn::Id<'d, route::KeyTag<ID>>;
    const TRANSACTION: bool = false;

    fn select(
        source: Source<'a, 'd, ID, P>,
        _: &mut Option<storage::Remaining<'a, 'd, ID, P>>,
        _: &port::Port<'d, impl port::Instance<Policy = P>, ID>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Option<(Source<'a, 'd, ID, P>, Self)> {
        Some((source, ()))
    }

    fn commit(self, connection: Self::Target) -> Self::Target {
        connection
    }
}

impl<'a, 'd, const ID: u8, P: Policy> Source<'a, 'd, ID, P> {
    pub(crate) fn ready(&self) -> slot::Ready<'a, 'd, ID> {
        match self {
            Self::Shared(listed) => slot::Ready::listed(listed),
            Self::Exclusive(ready) => ready.reborrow(),
        }
    }

    pub(crate) fn reprioritize(self, depth: cartel_core::reply::order::Depth) {
        if P::Order::RANKED
            && let Self::Shared(listed) = self
        {
            listed.reprioritize(depth);
        }
    }

    pub(crate) fn into_listed(self) -> Option<storage::Listed<'a, 'd, ID, P>> {
        match self {
            Self::Shared(listed) => Some(listed),
            Self::Exclusive(_) => None,
        }
    }
}

impl<'d, const ID: u8, P: Policy> Shared<'d, ID, P> {
    pub(crate) fn try_register<'target, 'poll>(
        &'target self,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: pin::Pin<&context::Context<'poll, 'd>>,
    ) -> Result<(), wait::Error<'d>> {
        self.ready_waiters.try_register(waiter, ctx)
    }

    pub(crate) fn select(
        &self,
        target: &api::Target<'d, ID>,
    ) -> Result<Option<Source<'_, 'd, ID, P>>, api::Target<'d, ID>> {
        let target = *target;
        let token = target.connection();
        let generation = target.generation();
        let entry = self.entry(token.index().into_usize()).ok_or(target)?;
        let slot = entry.slot();
        let ready = slot.select(token, generation).ok_or(target)?;
        if slot.is_receiving() {
            return Ok(None);
        }
        let source = if generation.is_some() {
            Source::Exclusive(ready)
        } else {
            let Some(listed) = entry.listed() else {
                return Ok(None);
            };
            Source::Shared(listed)
        };
        Ok(Some(source))
    }
}
