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
    port::{RESPONSE_TIMEOUT, Release, app::Root},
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
        self.get(token.index().into_usize())?.target(token)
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
                connection: id,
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
        let conn = self.get(token.index().into_usize())?;
        let id = conn.mark_ready(token)?;
        self.active.set(Active(self.active.get().0.wrapping_add(1)));
        Some(slot::Bound {
            slot: conn,
            connection: id,
        })
    }

    pub(super) fn fail(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        fail: client::Failure<'d>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        let conn = self.get(token.index().into_usize())?;
        let id = {
            // SAFETY: this thread-local leaf replaces only Copy Bound variants
            // or a resource-free remote-close cause refined by EOF validation.
            // No callback runs while phase is borrowed; rejected owners remain untouched.
            let phase = unsafe { &mut *conn.phase.get() };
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
                    let id = closing.bound.connection;
                    closing.failure = fail;
                    return Some(slot::Bound {
                        slot: conn,
                        connection: id,
                    });
                }
                State::Initializing(bound) if bound.connection == token => {
                    let bound = *bound;
                    *phase = State::Closing(Closing {
                        bound,
                        failure: fail,
                    });
                    return Some(slot::Bound {
                        slot: conn,
                        connection: bound.connection,
                    });
                }
                State::Shared(bound, _) | State::Exclusive(bound, _)
                    if bound.connection == token =>
                {
                    *bound
                }
                _ => return None,
            };
            *phase = State::Closing(Closing {
                bound,
                failure: fail,
            });
            bound.connection
        };
        self.active.set(Active(self.active.get().0.wrapping_sub(1)));
        Some(slot::Bound {
            slot: conn,
            connection: id,
        })
    }

    pub(super) fn reconnect(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        let conn = self.get(token.index().into_usize())?;
        // SAFETY: this thread-local transition moves only Copy fields and ends the
        // exclusive phase borrow before waking the bound target.
        let phase = unsafe { &mut *conn.phase.get() };
        let bound = match phase {
            State::Shared(bound, _) | State::Exclusive(bound, _) if bound.connection == token => {
                *bound
            }
            _ => return None,
        };
        *phase = State::Reconnecting(bound);
        bound.ready.wake();
        self.active.set(Active(self.active.get().0.wrapping_sub(1)));
        Some(slot::Bound {
            slot: conn,
            connection: bound.connection,
        })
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
        let conn = self.get(token.index().into_usize())?;
        let (id, frontier) = conn.0.state().bound(token)?;
        Some((
            slot::Bound {
                slot: conn,
                connection: id,
            },
            frontier,
        ))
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

    pub(super) fn exclusive(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        let conn = self.get(token.index().into_usize())?;
        let (id, access) = conn.access()?;
        (id == token && access == Access::Exclusive).then_some(slot::Bound {
            slot: conn,
            connection: id,
        })
    }

    pub(crate) fn failure(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<(slot::Bound<'_, 'd, ID>, client::Failure<'d>)> {
        let conn = self.get(token.index().into_usize())?;
        let (id, failure) = conn.failure(token)?;
        Some((
            slot::Bound {
                slot: conn,
                connection: id,
            },
            failure,
        ))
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

#[derive(Clone, Copy)]
pub(in crate::port) enum Acquire {
    Acquired,
    Stale,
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

    fn bound(&self) -> Option<Bound<'d, ID>> {
        Some(match self {
            State::Vacant => return None,
            State::Initializing(bound)
            | State::Shared(bound, _)
            | State::Exclusive(bound, _)
            | State::Reconnecting(bound) => *bound,
            State::Closing(closing) => closing.bound,
        })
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
    pub(in crate::port) fn wake(&self) {
        // SAFETY: this thread-local leaf only copies the ready capability.
        // The phase borrow ends before invoking the external wake operation.
        let ready = unsafe { &*self.phase.get() }
            .bound()
            .map(|bound| bound.ready);
        if let Some(ready) = ready {
            ready.wake();
        }
    }

    pub(in crate::port) fn target(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Option<ready::Target<'d>> {
        // SAFETY: this thread-local leaf only reads Copy identity fields;
        // no callback runs and no reference into the phase escapes.
        unsafe { &*self.phase.get() }
            .bound()
            .filter(|bound| bound.connection == token)
            .map(|bound| bound.ready)
    }

    fn bound(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Option<(conn::Id<'d, route::KeyTag<ID>>, Option<[Cutoff; 2]>)> {
        let (id, frontier) = {
            // SAFETY: this thread-local leaf copies the phase fields before
            // invoking its private projection; no phase reference escapes.
            let (bound, frontier) = match unsafe { &*self.phase.get() } {
                State::Vacant => return None,
                State::Shared(bound, frontier) | State::Exclusive(bound, frontier) => {
                    (bound, Some(*frontier))
                }
                State::Initializing(bound) | State::Reconnecting(bound) => (bound, None),
                State::Closing(closing) => (&closing.bound, None),
            };
            (bound.connection, frontier)
        };
        if id != token {
            return None;
        }
        Some((id, frontier))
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

    fn mark_ready(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Option<conn::Id<'d, route::KeyTag<ID>>> {
        // SAFETY: this closed transition changes only Copy fields before any external effect.
        let phase = unsafe { &mut *self.phase.get() };
        match phase {
            State::Initializing(bound) if bound.connection == token => {
                let bound = *bound;
                *phase = State::Shared(bound, [Cutoff::EMPTY; 2]);
                Some(bound.connection)
            }
            _ => None,
        }
    }

    pub(in crate::port) fn access(&self) -> Option<(conn::Id<'d, route::KeyTag<ID>>, Access)> {
        // SAFETY: this thread-local leaf only returns Copy fields;
        // no callback runs and the phase reference stays within this match.
        match unsafe { &*self.phase.get() } {
            State::Shared(bound, _) => Some((bound.connection, Access::Shared)),
            State::Exclusive(bound, _) => Some((bound.connection, Access::Exclusive)),
            _ => None,
        }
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

    /// The caller just removed this route from the idle FIFO. Publication checks
    /// both lanes are empty; shared admission and withdrawal unlink that FIFO.
    pub(in crate::port) fn acquire(&self, token: conn::Id<'d, route::KeyTag<ID>>) -> Acquire {
        // SAFETY: this closed transition changes only Copy fields before any external effect.
        let phase = unsafe { &mut *self.phase.get() };
        match phase {
            State::Shared(bound, frontier) if bound.connection == token => {
                *phase = State::Exclusive(*bound, *frontier);
                Acquire::Acquired
            }
            _ => Acquire::Stale,
        }
    }

    /// The affine lease may outlive retirement; only its own live generation becomes shared.
    pub(in crate::port) fn release(&self, token: conn::Id<'d, route::KeyTag<ID>>) -> Release {
        // SAFETY: this closed transition changes only Copy fields before any external effect.
        let phase = unsafe { &mut *self.phase.get() };
        match phase {
            State::Exclusive(bound, frontier) if bound.connection == token => {
                *phase = State::Shared(*bound, *frontier);
                Release::Shared
            }
            _ => Release::Retired,
        }
    }

    pub(in crate::port) fn failure(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Option<(conn::Id<'d, route::KeyTag<ID>>, client::Failure<'d>)> {
        // SAFETY: this thread-local observation only retains the same immutable owner;
        // no callback runs and no reference into the phase escapes.
        match unsafe { &*self.phase.get() } {
            State::Closing(closing) if closing.bound.connection == token => Some((
                closing.bound.connection,
                client::Failure::from(&closing.failure),
            )),
            State::Reconnecting(bound) if bound.connection == token => Some((
                bound.connection,
                client::Failure::RequestTimeout(RESPONSE_TIMEOUT),
            )),
            _ => None,
        }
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
