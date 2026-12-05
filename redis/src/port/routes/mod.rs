use std::{cell, mem};

use cartel_core::reply::order::Cutoff;

use dope::{
    core::driver::{route, schedule::ready},
    manifold::client::{
        close,
        conn::{self, Id, Retired},
    },
};
use o3::{
    alloc, depot,
    depot::{index::Initialized, queue::indexed::fifo::store},
};

use crate::protocol::parser::frame::Plan;
use crate::{
    client,
    port::{RESPONSE_TIMEOUT, app::Root},
};
use o3::base::cell::region;

pub(crate) mod slot;

use slot::Slot;

/// Counts exactly the shared or exclusive connections owned by these routes.
/// Initializing → Shared adds; Shared/Exclusive → Closing/Reconnecting removes.
/// Each transition consumes its phase, bounding the count by the fixed capacity.
#[derive(Clone, Copy)]
#[repr(transparent)]
struct Active(usize);

pub(crate) struct Routes<'d, const ID: u8> {
    conns: store::Store<Id<'d, route::KeyTag<ID>>, Conn<'d, ID>, 2, ()>,
    next: cell::Cell<usize>,
    active: cell::Cell<Active>,
}

impl<'d, const ID: u8> Routes<'d, ID> {
    pub(in crate::port) fn try_new(capacity: usize) -> Result<Self, alloc::Error> {
        Ok(Self {
            conns: store::Store::try_new(capacity)?,
            next: cell::Cell::new(0),
            active: cell::Cell::new(Active(0)),
        })
    }

    pub(crate) fn target(&self, token: Id<'d, route::KeyTag<ID>>) -> Option<ready::Target<'d>> {
        let slot = self.get(token.index().into_usize())?;
        // SAFETY: only the ready capability is copied from this thread-local phase.
        let (bound, _) = unsafe { &*slot.phase.get() }.bound()?;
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
        self.active.get().0 != 0
    }

    pub(super) fn mark_ready(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        let slot = self.get(token.index().into_usize())?;
        // SAFETY: this closed transition changes only Copy fields before any external effect.
        let phase = unsafe { &mut *slot.phase.get() };
        match phase {
            State::Initializing(bound) if bound.connection == token => {
                *phase = State::Shared(*bound, [Cutoff::EMPTY; 2]);
            }
            _ => return None,
        }
        self.active.set(Active(self.active.get().0.wrapping_add(1)));
        Some(slot::Bound { slot, id: token })
    }

    pub(super) fn fail(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        fail: client::Failure<'d>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        let slot = self.get(token.index().into_usize())?;
        // SAFETY: the only replaced owners are Copy bindings or a resource-free remote-close cause.
        let phase = unsafe { &mut *slot.phase.get() };
        let bound = match phase {
            State::Closing(closing)
                if closing.bound.connection == token
                    && matches!(
                        closing.failure,
                        client::Failure::Closed(close::Reason::Remote)
                    )
                    && matches!(
                        fail,
                        client::Failure::Protocol(
                            crate::protocol::Error::Truncated(_)
                                | crate::protocol::Error::Unparsed { .. }
                        ) | client::Failure::ResponseFrameCapacity(_)
                    ) =>
            {
                closing.failure = fail;
                return Some(slot::Bound { slot, id: token });
            }
            State::Initializing(bound) if bound.connection == token => *bound,
            State::Shared(bound, _) | State::Exclusive(bound, _) if bound.connection == token => {
                self.active.set(Active(self.active.get().0.wrapping_sub(1)));
                *bound
            }
            _ => return None,
        };
        *phase = State::Closing(Closing {
            bound,
            failure: fail,
        });
        Some(slot::Bound { slot, id: token })
    }

    pub(super) fn reconnect(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        let slot = self.get(token.index().into_usize())?;
        // SAFETY: this thread-local transition moves only Copy fields and ends the
        // exclusive phase borrow before waking the bound target.
        let phase = unsafe { &mut *slot.phase.get() };
        let bound = match phase {
            State::Shared(bound, _) | State::Exclusive(bound, _) if bound.connection == token => {
                *bound
            }
            _ => return None,
        };
        *phase = State::Reconnecting(bound);
        bound.ready.wake();
        self.active.set(Active(self.active.get().0.wrapping_sub(1)));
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
        // SAFETY: native retirement owns this slot; no phase loan escapes.
        // Its concrete buffer owners only refund, recycle or deallocate; none reenters the Port.
        unsafe { *conn.phase.get() = State::Vacant };
    }

    pub(crate) fn bound(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<(slot::Bound<'_, 'd, ID>, Option<[Cutoff; 2]>)> {
        let slot = self.get(token.index().into_usize())?;
        // SAFETY: both fields are copied from the current phase before the slot is returned.
        let (bound, frontier) = unsafe { &*slot.phase.get() }.bound()?;
        if bound.connection != token {
            return None;
        }
        let frontier = frontier.copied();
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
        // SAFETY: this closed transition borrows the phase only through the non-reentrant cutoff read.
        let phase = unsafe { &mut *conn.phase.get() };
        let Some((id, _, [first, last])) = phase.frontier(token) else {
            return;
        };
        // SAFETY: the received cutoff and accepted id belong to this exact Port.
        *last = if unsafe { port.lane(id).contains(cutoff, region) } {
            cutoff
        } else {
            Cutoff::EMPTY
        };
        if !prefix {
            *first = *last;
        }
    }

    pub(crate) fn failure(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<(slot::Bound<'_, 'd, ID>, client::Failure<'d>)> {
        let slot = self.get(token.index().into_usize())?;
        // SAFETY: only the exact failure of this generation is retained. No phase loan escapes.
        let cause = match unsafe { &*slot.phase.get() } {
            State::Closing(closing) if closing.bound.connection == token => {
                client::Failure::from(&closing.failure)
            }
            State::Reconnecting(bound) if bound.connection == token => {
                client::Failure::RequestTimeout(RESPONSE_TIMEOUT)
            }
            _ => return None,
        };
        Some((slot::Bound { slot, id: token }, cause))
    }
}

const _: [(); mem::size_of::<usize>()] = [(); mem::size_of::<Active>()];
const _: [(); 48] = [(); mem::size_of::<Routes<'_, 0>>()];

#[derive(Clone, Copy)]
struct Bound<'d, const ID: u8> {
    connection: Id<'d, route::KeyTag<ID>>,
    ready: ready::Target<'d>,
}

struct Closing<'d, const ID: u8> {
    bound: Bound<'d, ID>,
    failure: client::Failure<'d>,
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

enum State<'d, const ID: u8> {
    Vacant,
    Initializing(Bound<'d, ID>),
    Shared(Bound<'d, ID>, [Cutoff; 2]),
    Exclusive(Bound<'d, ID>, [Cutoff; 2]),
    Closing(Closing<'d, ID>),
    Reconnecting(Bound<'d, ID>),
}

impl<'d, const ID: u8> State<'d, ID> {
    fn frontier(
        &mut self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<(Id<'d, route::KeyTag<ID>>, Access, &mut [Cutoff; 2])> {
        let (bound, access, frontier) = match self {
            Self::Shared(bound, frontier) => (bound, Access::Shared, frontier),
            Self::Exclusive(bound, frontier) => (bound, Access::Exclusive, frontier),
            _ => return None,
        };
        (bound.connection == token).then_some((bound.connection, access, frontier))
    }

    fn bound(&self) -> Option<(&Bound<'d, ID>, Option<&[Cutoff; 2]>)> {
        match self {
            State::Vacant => None,
            State::Initializing(bound) | State::Reconnecting(bound) => Some((bound, None)),
            State::Shared(bound, frontier) | State::Exclusive(bound, frontier) => {
                Some((bound, Some(frontier)))
            }
            State::Closing(closing) => Some((&closing.bound, None)),
        }
    }
}

pub(crate) struct Conn<'d, const ID: u8> {
    phase: cell::UnsafeCell<State<'d, ID>>,
}

impl<'d, const ID: u8> Default for Conn<'d, ID> {
    fn default() -> Self {
        Self {
            phase: cell::UnsafeCell::new(State::Vacant),
        }
    }
}

impl<'d, const ID: u8> Conn<'d, ID> {
    pub(in crate::port) fn bind(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        ready: ready::Target<'d>,
    ) -> Bind {
        // SAFETY: this closed transition changes only Copy fields before any external effect.
        let phase = unsafe { &mut *self.phase.get() };
        match phase {
            State::Vacant => {
                *phase = State::Initializing(Bound {
                    connection: id,
                    ready,
                });
                Bind::Bound
            }
            _ => Bind::Occupied,
        }
    }

    pub(crate) fn target<const EXCLUSIVE: bool>(
        &self,
    ) -> Option<(Id<'d, route::KeyTag<ID>>, ready::Target<'d>)> {
        // SAFETY: only the installed generation and its matching wake target escape this read.
        let bound = match unsafe { &*self.phase.get() } {
            State::Shared(bound, _) if !EXCLUSIVE => bound,
            State::Exclusive(bound, _) if EXCLUSIVE => bound,
            _ => return None,
        };
        Some((bound.connection, bound.ready))
    }

    pub(crate) fn publish(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
        finality: bool,
    ) -> Option<Access> {
        // SAFETY: this closed transition changes Copy fields and calls no external code.
        let phase = unsafe { &mut *self.phase.get() };
        let (_, access, [first, last]) = phase.frontier(token)?;
        if finality {
            *last = Cutoff::EMPTY;
        }
        *first = *last;
        Some(access)
    }

    pub(in crate::port) fn lease<const EXCLUSIVE: bool>(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<Id<'d, route::KeyTag<ID>>> {
        // SAFETY: this closed transition changes only Copy fields before any external effect.
        let phase = unsafe { &mut *self.phase.get() };
        let (bound, frontier) = match phase {
            State::Shared(bound, frontier) if EXCLUSIVE => (bound, frontier),
            State::Exclusive(bound, frontier) if !EXCLUSIVE => (bound, frontier),
            _ => return None,
        };
        if bound.connection != token {
            return None;
        }
        *phase = if EXCLUSIVE {
            State::Exclusive(*bound, *frontier)
        } else {
            State::Shared(*bound, *frontier)
        };
        Some(token)
    }

    pub(in crate::port) fn retry_reason(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Option<close::Reason> {
        // SAFETY: this thread-local read only inspects the phase and its Copy identity.
        match unsafe { &*self.phase.get() } {
            State::Reconnecting(bound) if bound.connection == token => {
                Some(client::Failure::RequestTimeout(RESPONSE_TIMEOUT).close_reason())
            }
            _ => None,
        }
    }
}

const _: () = {
    let closing = mem::size_of::<Closing<'_, 0>>();
    assert!(mem::size_of::<Bound<'_, 0>>() == 4 * mem::size_of::<usize>());
    assert!(closing == 11 * mem::size_of::<usize>());
    assert!(mem::size_of::<State<'_, 0>>() == closing);
    assert!(mem::size_of::<Conn<'_, 0>>() == closing);
};
