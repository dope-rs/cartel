use std::{cell, mem};

use cartel_core::reply::order::Cutoff;
use dope::{
    core::driver::{route, schedule::ready},
    manifold::client::{close, conn},
};

use crate::client;
use crate::port::schedule::routes::{Access, Acquire, Bind, Bound, Closing, State};
use crate::port::schedule::{RESPONSE_TIMEOUT, Release};

pub(crate) struct Conn<'d, const ID: u8> {
    pub(super) phase: cell::UnsafeCell<State<'d, ID>>,
}

impl<'d, const ID: u8> Default for Conn<'d, ID> {
    fn default() -> Self {
        Self {
            phase: cell::UnsafeCell::new(State::Vacant),
        }
    }
}

impl<'d, const ID: u8> Conn<'d, ID> {
    pub(in crate::port::schedule) fn wake(&self) {
        // SAFETY: this thread-local leaf only copies the ready capability.
        // The phase borrow ends before invoking the external wake operation.
        let ready = unsafe { &*self.phase.get() }
            .bound()
            .map(|bound| bound.ready);
        if let Some(ready) = ready {
            ready.wake();
        }
    }

    pub(in crate::port::schedule) fn target(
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

    pub(super) fn bound(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Option<(conn::Id<'d, route::KeyTag<ID>>, Option<[Cutoff; 2]>)> {
        let (connection, frontier) = {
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
        if connection != token {
            return None;
        }
        Some((connection, frontier))
    }
}

impl<'d, const ID: u8> Conn<'d, ID> {
    pub(in crate::port::schedule) fn bind(
        &self,
        connection: conn::Id<'d, route::KeyTag<ID>>,
        ready: ready::Target<'d>,
    ) -> Bind {
        // SAFETY: this closed transition changes only Copy fields before any external effect.
        let phase = unsafe { &mut *self.phase.get() };
        match phase {
            State::Vacant => {
                *phase = State::Initializing(Bound { connection, ready });
                Bind::Bound
            }
            _ => Bind::Occupied,
        }
    }

    pub(super) fn mark_ready(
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

    pub(in crate::port::schedule) fn access(
        &self,
    ) -> Option<(conn::Id<'d, route::KeyTag<ID>>, Access)> {
        // SAFETY: this thread-local leaf only returns Copy fields;
        // no callback runs and the phase reference stays within this match.
        match unsafe { &*self.phase.get() } {
            State::Shared(bound, _) => Some((bound.connection, Access::Shared)),
            State::Exclusive(bound, _) => Some((bound.connection, Access::Exclusive)),
            _ => None,
        }
    }

    pub(in crate::port::schedule) fn received<'s>(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
        cutoff: Cutoff,
        has_prefix: bool,
        region: &o3::base::cell::region::Token<o3::base::cell::region::Identity<'d>>,
        port: &crate::Port<'s, 'd, ID>,
    ) {
        // SAFETY: this closed transition borrows the phase only through the non-reentrant cutoff read.
        let phase = unsafe { &mut *self.phase.get() };
        let Some((connection, _, [first, last])) = phase.frontier(token) else {
            return;
        };
        // SAFETY: the received cutoff and accepted connection belong to this exact Port.
        *last = if unsafe { port.lane(connection).contains_cutoff(cutoff, region) } {
            cutoff
        } else {
            Cutoff::EMPTY
        };
        if !has_prefix {
            *first = *last;
        }
    }

    pub(in crate::port::schedule) fn published(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
        last_reply: bool,
    ) -> bool {
        // SAFETY: this closed transition changes Copy fields and calls no external code.
        let phase = unsafe { &mut *self.phase.get() };
        let Some((_, access, [first, last])) = phase.frontier(token) else {
            return false;
        };
        if last_reply {
            *last = Cutoff::EMPTY;
        }
        *first = *last;
        access == Access::Shared
    }

    /// The caller just removed this route from the idle FIFO. Publication checks
    /// both lanes are empty; shared admission and withdrawal unlink that FIFO.
    pub(in crate::port::schedule) fn acquire(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Acquire {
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
    pub(in crate::port::schedule) fn release(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Release {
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

    pub(in crate::port::schedule) fn failure(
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

    pub(in crate::port::schedule) fn retry_reason(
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
    let closing = mem::size_of::<Closing<'static, 0>>();
    assert!(mem::size_of::<Bound<'static, 0>>() == 4 * mem::size_of::<usize>());
    assert!(closing == 11 * mem::size_of::<usize>());
    assert!(mem::size_of::<State<'static, 0>>() == closing);
    assert!(mem::size_of::<Conn<'static, 0>>() == closing);
};
