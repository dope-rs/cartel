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
use o3::{
    alloc, depot,
    depot::{index::Initialized, queue::indexed::fifo::store},
};

use crate::{
    client,
    port::{RESPONSE_TIMEOUT, app::Root},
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
        let bound = slot.phase.get().bound()?;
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
        let State::Initializing(bound) = slot.phase.get() else {
            return None;
        };
        if bound.connection != token {
            return None;
        }
        slot.frontier.set([Cutoff::EMPTY; 2]);
        slot.phase.set(State::Shared(bound));
        self.active.set(self.active.get().wrapping_add(1));
        Some(slot::Bound { slot, id: token })
    }

    pub(super) fn close(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        cause: Closing<&client::Failure<'d>>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        let slot = self.get(token.index().into_usize())?;
        let phase = slot.phase.get();
        let bound = phase.bound()?;
        if bound.connection != token {
            return None;
        }
        let active = match (phase, cause) {
            (State::Shared(_) | State::Exclusive(_), _) => true,
            (State::Initializing(_), Closing::Native | Closing::Remote | Closing::Failure(_)) => {
                false
            }
            (
                State::Closing(_, Closing::Remote),
                Closing::Failure(
                    client::Failure::Protocol(
                        crate::protocol::Error::Truncated(_)
                        | crate::protocol::Error::Unparsed { .. },
                    )
                    | client::Failure::ResponseFrameCapacity(_),
                ),
            ) => false,
            _ => return None,
        };
        let closing = match cause {
            Closing::Remote => Closing::Remote,
            Closing::Native => Closing::Native,
            Closing::Failure(_) => Closing::Failure(()),
            Closing::Timeout => Closing::Timeout,
        };
        slot.phase.set(State::Closing(bound, closing));
        if matches!(closing, Closing::Timeout) {
            bound.ready.wake();
        }
        if active {
            self.active.set(self.active.get().wrapping_sub(1));
        }
        Some(slot::Bound { slot, id: token })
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
        let index = proof.connection().index().into_usize();
        // SAFETY: the invariant source is this Port domain. Its unique admitted
        // slot remains initialized and closing until this consuming callback;
        // the projection retains the exact FIFO's original shared borrow.
        let live: depot::raw::Proof<_, Initialized<()>> =
            unsafe { depot::raw::Proof::new((&self.conns, index)) };
        let conn = Slot(live.into());
        conn.phase.set(State::Vacant);
    }

    pub(super) fn request(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<Result<Id<'d, route::KeyTag<ID>>, close::Reason>> {
        let slot = self.get(token.index().into_usize())?;
        let phase = slot.phase.get();
        let bound = phase.bound()?;
        if bound.connection != token {
            return None;
        }
        Some(match phase {
            State::Closing(_, Closing::Timeout) => {
                Err(client::Failure::RequestTimeout(RESPONSE_TIMEOUT).close_reason())
            }
            _ => Ok(bound.connection),
        })
    }

    pub(crate) fn bound(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<(slot::Bound<'_, 'd, ID>, Option<[Cutoff; 2]>)> {
        let slot = self.get(token.index().into_usize())?;
        let phase = slot.phase.get();
        if phase.bound()?.connection != token {
            return None;
        }
        let frontier = match phase {
            State::Shared(_) | State::Exclusive(_) => Some(slot.frontier.get()),
            _ => None,
        };
        Some((slot::Bound { slot, id: token }, frontier))
    }

    pub(crate) fn received<'s>(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
        cutoff: Cutoff,
        prefix: bool,
        region: &region::Token<region::Identity<'d>>,
        port: &crate::Port<'s, 'd, ID>,
    ) {
        let Some(conn) = self.get(token.index().into_usize()) else {
            return;
        };
        if conn.phase.get().access(token).is_none() {
            return;
        }
        // SAFETY: the received cutoff and accepted id belong to this exact Port.
        let last = if unsafe { port.lane(token).contains(cutoff, region) } {
            cutoff
        } else {
            Cutoff::EMPTY
        };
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
    let State::Closing(bound, closing) = slot.phase.get() else {
        return egress::Cleared::Done;
    };
    if bound.connection != token {
        return egress::Cleared::Done;
    }
    let cause = match closing {
        Closing::Remote => client::Failure::from_close(close::Reason::Remote),
        Closing::Native => client::Failure::from_close(native),
        Closing::Timeout => client::Failure::RequestTimeout(RESPONSE_TIMEOUT),
        Closing::Failure(()) => {
            let record = region.borrow(&port.activity.failures);
            let Some(cause) = record.for_replies(reply::raw::LaneIndex::from_conn(token.lane()))
            else {
                return egress::Cleared::Done;
            };
            cause
        }
    };
    match port.lane(token).fail(work, region, &cause) {
        reply::Progress::Pending(_) => egress::Cleared::Retry,
        reply::Progress::Complete(_) => egress::Cleared::Done,
    }
}

const _: [(); 48] = [(); mem::size_of::<Routes<'_, 0>>()];

#[derive(Clone, Copy)]
struct Bound<'d, const ID: u8> {
    connection: Id<'d, route::KeyTag<ID>>,
    ready: ready::Target<'d>,
}

#[derive(Clone, Copy)]
pub(crate) enum Closing<E> {
    Remote,
    Native,
    Failure(E),
    Timeout,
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
enum State<'d, const ID: u8> {
    Vacant,
    Initializing(Bound<'d, ID>),
    Shared(Bound<'d, ID>),
    Exclusive(Bound<'d, ID>),
    Closing(Bound<'d, ID>, Closing<()>),
}

impl<'d, const ID: u8> State<'d, ID> {
    fn access(self, token: Id<'d, route::KeyTag<ID>>) -> Option<Access> {
        match self {
            Self::Shared(bound) if bound.connection == token => Some(Access::Shared),
            Self::Exclusive(bound) if bound.connection == token => Some(Access::Exclusive),
            _ => None,
        }
    }

    fn bound(self) -> Option<Bound<'d, ID>> {
        match self {
            Self::Vacant => None,
            Self::Initializing(bound)
            | Self::Shared(bound)
            | Self::Exclusive(bound)
            | Self::Closing(bound, _) => Some(bound),
        }
    }
}

pub(crate) struct Conn<'d, const ID: u8> {
    phase: cell::Cell<State<'d, ID>>,
    frontier: cell::Cell<[Cutoff; 2]>,
}

impl<'d, const ID: u8> Default for Conn<'d, ID> {
    fn default() -> Self {
        Self {
            phase: cell::Cell::new(State::Vacant),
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
        match self.phase.get() {
            State::Vacant => {
                self.phase.set(State::Initializing(Bound {
                    connection: id,
                    ready,
                }));
                Bind::Bound
            }
            _ => Bind::Occupied,
        }
    }

    pub(crate) fn target<const EXCLUSIVE: bool>(
        &self,
    ) -> Option<(Id<'d, route::KeyTag<ID>>, ready::Target<'d>)> {
        let bound = match self.phase.get() {
            State::Shared(bound) if !EXCLUSIVE => bound,
            State::Exclusive(bound) if EXCLUSIVE => bound,
            _ => return None,
        };
        Some((bound.connection, bound.ready))
    }

    pub(crate) fn publish(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
        finality: bool,
    ) -> Option<Access> {
        let access = self.phase.get().access(token)?;
        let last = if finality {
            Cutoff::EMPTY
        } else {
            self.frontier.get()[1]
        };
        self.frontier.set([last; 2]);
        Some(access)
    }

    pub(in crate::port) fn lease<const EXCLUSIVE: bool>(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<Id<'d, route::KeyTag<ID>>> {
        let bound = match self.phase.get() {
            State::Shared(bound) if EXCLUSIVE => bound,
            State::Exclusive(bound) if !EXCLUSIVE => bound,
            _ => return None,
        };
        if bound.connection != token {
            return None;
        }
        self.phase.set(if EXCLUSIVE {
            State::Exclusive(bound)
        } else {
            State::Shared(bound)
        });
        Some(token)
    }
}

const _: () = {
    assert!(mem::size_of::<Bound<'_, 0>>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Conn<'_, 0>>() <= 7 * mem::size_of::<usize>());
};
