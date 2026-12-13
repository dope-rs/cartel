use std::{cell, mem};

use cartel_core::reply;

use dope::manifold::network::conn::{
    egress,
    identity::{Bind, Binding},
};
use dope::{
    core::driver::{
        route,
        schedule::{app::Work, ready},
    },
    manifold::client::{
        close,
        conn::{self, Id, Retired},
    },
};
use o3::{alloc, base::cell::region, depot::queue::links};

use crate::{
    client,
    port::{Key, Path, REPLY_DUE, app::Root},
    protocol::parser::frame::Plan,
};

pub(crate) mod slot;

pub(crate) struct Routes<'d, const ID: u8> {
    pub(super) conns: links::raw::Rows<'d, Path<ID>, Conn<'d, ID>>,
    /// The number of ready generations, including exclusive leases.
    active: cell::Cell<usize>,
}

impl<'d, const ID: u8> Routes<'d, ID> {
    pub(super) fn try_new(plan: links::raw::Plan<'d, Path<ID>>) -> Result<Self, alloc::Error> {
        Ok(Self {
            conns: links::raw::Rows::try_new(plan, ())?,
            active: cell::Cell::new(0),
        })
    }

    pub(crate) fn target(&self, token: Id<'d, route::KeyTag<ID>>) -> Option<ready::Target<'d>> {
        Some(self.live(token)?.2)
    }

    pub(super) fn live(
        &self,
        id: Id<'d, route::KeyTag<ID>>,
    ) -> Option<(slot::Slot<'_, 'd, ID>, State, ready::Target<'d>)> {
        let (key, conn) = self.conns.select(id.index().into_usize())?;
        let slot = slot::Slot { key, conn, id };
        let (phase, ready) = slot.live()?;
        Some((slot, phase, ready))
    }

    pub(crate) fn is_active(&self) -> bool {
        self.active.get() != 0
    }

    pub(super) fn mark_ready(&self, token: Id<'d, route::KeyTag<ID>>) -> Option<Key<'d, ID>> {
        let (slot, State::Initializing, _) = self.live(token)? else {
            return None;
        };
        slot.phase.set(State::Shared);
        self.active.set(self.active.get().wrapping_add(1));
        self.conns.push_if_idle(().into(), slot.key);
        Some(slot.key)
    }

    pub(super) fn close(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        cause: Closing<&client::Recorded<'d>>,
    ) -> Option<Key<'d, ID>> {
        let (slot, phase, ready) = self.live(token)?;
        let closing = match cause {
            Closing::Remote => Closing::Remote,
            Closing::Native => Closing::Native,
            Closing::Failure(_) => Closing::Failure(()),
            Closing::Timeout => Closing::Timeout,
            Closing::Cancel => Closing::Cancel,
        };
        match (phase, cause) {
            (
                State::Shared
                | State::Released
                | State::Exclusive
                | State::Pending
                | State::Session
                | State::Subscribing
                | State::Subscribed,
                _,
            ) => {
                if matches!(phase, State::Shared | State::Released) {
                    self.conns.remove(slot.key);
                }
                self.close_active(&slot, closing, ready);
            }
            (State::Initializing, Closing::Native | Closing::Remote | Closing::Failure(_))
            | (
                State::Closing(Closing::Remote),
                Closing::Failure(client::Recorded::Reply(
                    client::Failure::Protocol(
                        crate::protocol::Error::Truncated(_)
                        | crate::protocol::Error::Unparsed { .. },
                    )
                    | client::Failure::ResponseFrameCapacity(_),
                )),
            ) => slot.phase.set(State::Closing(closing)),
            _ => return None,
        }
        Some(slot.key)
    }

    fn close_active(&self, slot: &Conn<'d, ID>, closing: Closing<()>, ready: ready::Target<'d>) {
        slot.phase.set(State::Closing(closing));
        if matches!(closing, Closing::Timeout | Closing::Cancel) {
            ready.wake();
        }
        self.active.set(self.active.get().wrapping_sub(1));
    }

    /// The exact endpoint's native retirement consumes its admitted closing slot.
    /// Rejected activations never attach; the immutable root cannot replace this FIFO.
    pub(crate) fn retire<'r, 's, P, I: Unpin, const EXPECTED: i64, const COUNT: usize>(
        &self,
        proof: Retired<'d, route::KeyTag<ID>, Plan<I, EXPECTED, COUNT, &'r P>>,
    ) where
        'd: 's,
        's: 'r,
        P: Root<'d, ID, Port = crate::Port<'s, 'd, ID>>,
    {
        let id = proof.connection();
        let Some((_, row)) = self.conns.select(id.index().into_usize()) else {
            unreachable!("retire")
        };
        row.binding.clear(id);
    }

    pub(crate) fn bound(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<(slot::Slot<'_, 'd, ID>, Option<Access>)> {
        let (slot, phase, _) = self.live(token)?;
        let access = match phase {
            State::Shared => Some(Access::Shared),
            State::Released => Some(Access::Released),
            State::Exclusive | State::Pending | State::Session => Some(Access::Exclusive),
            State::Subscribing => Some(Access::Subscribing),
            State::Subscribed => Some(Access::Subscriber),
            _ => None,
        };
        Some((slot, access))
    }
}

pub(crate) fn clear<'s, 'd, const ID: u8>(
    port: &crate::Port<'s, 'd, ID>,
    token: Id<'d, route::KeyTag<ID>>,
    native: close::Reason,
    work: Work<'_, 'd>,
    region: &mut region::Token<region::Identity<'d>>,
) -> egress::Cleared {
    let Some((slot, State::Closing(closing), _)) = port.routes.live(token) else {
        return egress::Cleared::Done;
    };
    let lane = port.responses.lane(slot.key);
    let cause = match closing {
        Closing::Remote => client::Failure::from_close(close::Reason::Remote),
        Closing::Native => client::Failure::from_close(native),
        Closing::Cancel => client::Failure::from_close(close::Reason::Local(
            close::LocalOrigin::OperationCancelled,
        )),
        Closing::Timeout => client::Failure::RequestTimeout(REPLY_DUE),
        Closing::Failure(()) => {
            let record = region.borrow(&port.activity.failures);
            let Some(cause) = record.for_replies(lane) else {
                return egress::Cleared::Done;
            };
            *cause
        }
    };
    match lane.fail(work, region, &cause) {
        reply::Progress::Pending(_) => egress::Cleared::Retry,
        reply::Progress::Complete(_) => egress::Cleared::Done,
    }
}

const _: [(); 32] = [(); mem::size_of::<Routes<'_, 0>>()];

type Bound<'d, const ID: u8> = Binding<Id<'d, route::KeyTag<ID>>, ready::Target<'d>>;

#[derive(Clone, Copy)]
pub(crate) enum Closing<E> {
    Remote,
    Native,
    Failure(E),
    Timeout,
    Cancel,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    Shared,
    Released,
    Exclusive,
    Subscribing,
    Subscriber,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum State {
    Initializing,
    Shared,
    Released,
    Exclusive,
    Pending,
    Session,
    Subscribing,
    Subscribed,
    Closing(Closing<()>),
}

pub(crate) struct Conn<'d, const ID: u8> {
    pub(super) phase: cell::Cell<State>,
    pub(super) binding: Bound<'d, ID>,
}

impl<const ID: u8> From<()> for Conn<'_, ID> {
    fn from((): ()) -> Self {
        Self {
            phase: cell::Cell::new(State::Initializing),
            binding: Binding::new(),
        }
    }
}

impl<'d, const ID: u8> Conn<'d, ID> {
    pub(in crate::port) fn bind(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        ready: ready::Target<'d>,
    ) -> Bind {
        let bound = self.binding.bind(id, ready);
        if bound == Bind::Bound {
            self.phase.set(State::Initializing);
        }
        bound
    }
}

const _: () = {
    assert!(mem::size_of::<Bound<'_, 0>>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Conn<'_, 0>>() <= 7 * mem::size_of::<usize>());
};
