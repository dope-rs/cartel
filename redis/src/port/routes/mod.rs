use std::{cell, mem};

use cartel_core::reply::{self, order::Cutoff};

use dope::manifold::network::conn::egress;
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
use o3::{alloc, depot::queue::indexed::fifo::store};

use crate::{
    client,
    port::{RESPONSE_TIMEOUT, app::Root, sealed},
    protocol::parser::frame::Plan,
};
use o3::base::cell::region;

pub(crate) mod slot;

use slot::Slot;

pub(crate) struct Routes<'d, const ID: u8> {
    conns: store::Store<Id<'d, route::KeyTag<ID>>, Conn<'d, ID>, 2, ()>,
    next: cell::Cell<usize>,
    /// The number of ready generations, including exclusive leases.
    active: cell::Cell<usize>,
}

impl<'d, const ID: u8> Routes<'d, ID> {
    pub(in crate::port) fn try_new(capacity: usize) -> Result<Self, alloc::Error> {
        Ok(Self {
            conns: store::Store::try_new(capacity)?,
            next: cell::Cell::new(0),
            active: cell::Cell::new(0),
        })
    }

    pub(crate) fn target(&self, token: Id<'d, route::KeyTag<ID>>) -> Option<ready::Target<'d>> {
        let slot = self.get(token.index().into_usize())?;
        let (_, bound) = sealed::live(&slot)?;
        (bound.connection == token).then_some(bound.ready)
    }

    pub(super) fn get(&self, lane: usize) -> Option<Slot<'_, 'd, ID>> {
        self.conns.get(lane).map(Slot)
    }

    pub(super) fn len(&self) -> usize {
        self.conns.capacity()
    }

    pub(super) fn next(&self) -> Option<Slot<'_, 'd, ID>> {
        let len = self.conns.capacity();
        let index = self.next.get();
        let slot = self.get(index)?;
        self.next.set(if index + 1 == len { 0 } else { index + 1 });
        Some(slot)
    }

    pub(super) fn pop<const P: usize>(&self) -> Option<slot::Bound<'_, 'd, ID>> {
        self.conns
            .queue::<P>()
            .next()
            .map(|(slot, id)| slot::Bound {
                slot: Slot(slot),
                id,
            })
    }

    pub(super) fn front<const P: usize>(&self) -> Option<Id<'d, route::KeyTag<ID>>> {
        self.conns.queue::<P>().front()
    }

    pub(in crate::port) fn is_active(&self) -> bool {
        self.active.get() != 0
    }

    pub(super) fn mark_ready(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        let slot = self.get(token.index().into_usize())?;
        let (State::Initializing, bound) = sealed::live(&slot)? else {
            return None;
        };
        if bound.connection != token {
            return None;
        }
        slot.frontier.set([Cutoff::EMPTY; 2]);
        slot.phase.set(State::Shared);
        self.active.set(self.active.get().wrapping_add(1));
        Some(slot::Bound { slot, id: token })
    }

    pub(super) fn close(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        cause: Closing<&client::Recorded<'d>>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        let slot = slot::Bound {
            slot: self.get(token.index().into_usize())?,
            id: token,
        };
        let (phase, ready) = slot.live()?;
        let closing = match cause {
            Closing::Remote => Closing::Remote,
            Closing::Native => Closing::Native,
            Closing::Failure(_) => Closing::Failure(()),
            Closing::Timeout => Closing::Timeout,
            Closing::Cancel => Closing::Cancel,
        };
        match (phase, cause) {
            (State::Shared | State::Exclusive | State::Pending | State::Session, _) => {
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
        Some(slot)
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
        sealed::retired(&self.conns, proof).phase.set(State::Vacant);
    }

    pub(super) fn request(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<Result<Id<'d, route::KeyTag<ID>>, close::Reason>> {
        let slot = self.get(token.index().into_usize())?;
        let (phase, bound) = sealed::live(&slot)?;
        if bound.connection != token {
            return None;
        }
        Some(match phase {
            State::Closing(Closing::Cancel) => {
                Err(close::Reason::Local(close::LocalOrigin::OperationCancelled))
            }
            State::Closing(Closing::Timeout) => {
                Err(client::Failure::RequestTimeout(RESPONSE_TIMEOUT).close_reason())
            }
            _ => Ok(bound.connection),
        })
    }

    pub(crate) fn bound(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<(slot::Bound<'_, 'd, ID>, Option<Access>)> {
        let slot = self.get(token.index().into_usize())?;
        let (phase, bound) = sealed::live(&slot)?;
        if bound.connection != token {
            return None;
        }
        let access = match phase {
            State::Shared => Some(Access::Shared),
            State::Exclusive | State::Pending | State::Session => Some(Access::Exclusive),
            _ => None,
        };
        Some((slot::Bound { slot, id: token }, access))
    }

    pub(crate) fn received<'s>(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
        cutoff: Cutoff,
        prefix: bool,
        region: &region::Token<region::Identity<'d>>,
        port: &crate::Port<'s, 'd, ID>,
    ) {
        let Some((conn, Some(_))) = self.bound(token) else {
            return;
        };
        let last = sealed::frontier(port, token, cutoff, region);
        let first = if prefix { conn.frontier.get()[0] } else { last };
        conn.frontier.set([first, last]);
    }
}

pub(crate) fn clear<'s, 'd, const ID: u8>(
    port: &crate::Port<'s, 'd, ID>,
    token: Id<'d, route::KeyTag<ID>>,
    native: close::Reason,
    work: Work<'_, 'd>,
    region: &mut region::Token<region::Identity<'d>>,
) -> egress::Cleared {
    let Some(slot) = port.routes.get(token.index().into_usize()) else {
        return egress::Cleared::Done;
    };
    let Some((State::Closing(closing), bound)) = sealed::live(&slot) else {
        return egress::Cleared::Done;
    };
    if bound.connection != token {
        return egress::Cleared::Done;
    }
    let lane = port.lane(bound.connection);
    let cause = match closing {
        Closing::Remote => client::Failure::from_close(close::Reason::Remote),
        Closing::Native => client::Failure::from_close(native),
        Closing::Cancel => client::Failure::from_close(close::Reason::Local(
            close::LocalOrigin::OperationCancelled,
        )),
        Closing::Timeout => client::Failure::RequestTimeout(RESPONSE_TIMEOUT),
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

const _: [(); 48] = [(); mem::size_of::<Routes<'_, 0>>()];

#[derive(Clone, Copy)]
pub(super) struct Bound<'d, const ID: u8> {
    connection: Id<'d, route::KeyTag<ID>>,
    ready: ready::Target<'d>,
}

#[derive(Clone, Copy)]
pub(crate) enum Closing<E> {
    Remote,
    Native,
    Failure(E),
    Timeout,
    Cancel,
}

#[derive(Clone, Copy)]
pub(in crate::port) enum Bind {
    Bound,
    Occupied,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    Shared,
    Exclusive,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum State {
    Vacant,
    Initializing,
    Shared,
    Exclusive,
    Pending,
    Session,
    Closing(Closing<()>),
}

pub(crate) struct Conn<'d, const ID: u8> {
    pub(super) phase: cell::Cell<State>,
    pub(super) binding: cell::Cell<mem::MaybeUninit<Bound<'d, ID>>>,
    frontier: cell::Cell<[Cutoff; 2]>,
}

impl<const ID: u8> Default for Conn<'_, ID> {
    fn default() -> Self {
        Self {
            phase: cell::Cell::new(State::Vacant),
            binding: cell::Cell::new(mem::MaybeUninit::uninit()),
            frontier: cell::Cell::new([Cutoff::EMPTY; 2]),
        }
    }
}

impl<'d, const ID: u8> Conn<'d, ID> {
    pub(in crate::port) fn bind(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        ready: ready::Target<'d>,
    ) -> Bind {
        if !matches!(self.phase.get(), State::Vacant) {
            return Bind::Occupied;
        }
        self.binding.set(mem::MaybeUninit::new(Bound {
            connection: id,
            ready,
        }));
        self.phase.set(State::Initializing);
        Bind::Bound
    }

    pub(crate) fn target<const EXCLUSIVE: bool>(
        &self,
    ) -> Option<(Id<'d, route::KeyTag<ID>>, ready::Target<'d>)> {
        let (phase, bound) = sealed::live(self)?;
        match phase {
            State::Shared if !EXCLUSIVE => {}
            State::Exclusive | State::Pending | State::Session if EXCLUSIVE => {}
            _ => return None,
        }
        Some((bound.connection, bound.ready))
    }
}

const _: () = {
    assert!(mem::size_of::<Bound<'_, 0>>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Conn<'_, 0>>() <= 7 * mem::size_of::<usize>());
};
