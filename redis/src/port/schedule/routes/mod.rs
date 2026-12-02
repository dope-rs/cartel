use std::{cell, mem};

use cartel_core::reply::order::Cutoff;

use dope::{
    core::driver::{route, schedule::ready},
    manifold::client::{
        close,
        conn::{Id, Retired},
    },
};
use o3::{
    alloc, depot,
    depot::{index::Initialized, queue::indexed::fifo::store},
};

use crate::client;

mod conn;
pub(crate) mod slot;

pub(crate) use conn::Conn;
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
            .map(|(slot, connection)| slot::Bound {
                slot: Slot(slot),
                connection,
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
        let connection = conn.mark_ready(token)?;
        self.active.set(Active(self.active.get().0.wrapping_add(1)));
        Some(slot::Bound {
            slot: conn,
            connection,
        })
    }

    pub(super) fn fail(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        fail: client::Failure<'d>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        let conn = self.get(token.index().into_usize())?;
        let connection = {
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
                    let connection = closing.bound.connection;
                    closing.failure = fail;
                    return Some(slot::Bound {
                        slot: conn,
                        connection,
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
            connection,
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
        proof: Retired<
            'd,
            route::KeyTag<ID>,
            client::settings::init::Plan<I, EXPECTED, COUNT, &'r P>,
        >,
    ) where
        'd: 's,
        's: 'r,
        P: client::Root<'d, ID, Port = crate::Port<'s, 'd, ID>>,
    {
        let index = proof.connection().index().into_usize();
        // SAFETY: the invariant source is this Port domain. Its unique admitted
        // slot remains initialized and closing until this consuming callback;
        // the projection retains the exact FIFO's original shared borrow.
        let live: depot::raw::Proof<_, Initialized<()>> =
            unsafe { depot::raw::Proof::new((&self.conns, index)) };
        let conn = Slot(live.into());
        // SAFETY: native retirement holds this exact initialized slot; no phase loan escapes.
        let previous = unsafe { mem::replace(&mut *conn.phase.get(), State::Vacant) };
        drop(previous);
    }

    pub(crate) fn bound(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<(slot::Bound<'_, 'd, ID>, Option<[Cutoff; 2]>)> {
        let conn = self.get(token.index().into_usize())?;
        let (connection, frontier) = conn.0.state().bound(token)?;
        Some((
            slot::Bound {
                slot: conn,
                connection,
            },
            frontier,
        ))
    }

    pub(super) fn exclusive(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        let conn = self.get(token.index().into_usize())?;
        let (connection, access) = conn.access()?;
        (connection == token && access == Access::Exclusive).then_some(slot::Bound {
            slot: conn,
            connection,
        })
    }

    pub(super) fn failure(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<(slot::Bound<'_, 'd, ID>, client::Failure<'d>)> {
        let conn = self.get(token.index().into_usize())?;
        let (connection, failure) = conn.failure(token)?;
        Some((
            slot::Bound {
                slot: conn,
                connection,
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
pub(in crate::port::schedule) enum Bind {
    Bound,
    Occupied,
}

#[derive(Clone, Copy)]
pub(in crate::port::schedule) enum Acquire {
    Acquired,
    Stale,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::port::schedule) enum Access {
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
