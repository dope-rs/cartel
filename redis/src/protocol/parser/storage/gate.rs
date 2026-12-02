use dope::{
    core::driver::{route, schedule::ready},
    manifold::client::conn,
};
use o3::depot::queue::indexed::{fifo::store, shared};
use std::{cell, mem, num};

use super::{Error, Storage};
use crate::protocol::parser;

pub(in crate::protocol::parser) struct Waiting<'a, 'd> {
    slot: store::Entry<'a, ready::Target<'d>, cell::Cell<Option<ready::Target<'d>>>, 1, ()>,
    target: ready::Target<'d>,
}

pub(in crate::protocol::parser) enum Phase<'a, 'd> {
    Idle,
    Held,
    Waiting(Waiting<'a, 'd>),
}

/// An in-progress tape whose nodes are already in their final retained storage.
pub(crate) struct Builder<'a, 'd> {
    pub(in crate::protocol::parser) storage: &'a Storage<'d>,
    pub(in crate::protocol::parser) phase: Phase<'a, 'd>,
    pub(in crate::protocol::parser) tail: Option<parser::Key<parser::Occupied>>,
    pub(in crate::protocol::parser) len: u32,
    pub(in crate::protocol::parser) declared: u32,
    pub(in crate::protocol::parser) retained: u32,
}

impl<'d> Storage<'d> {
    pub(in crate::protocol::parser) fn builder(&self) -> Builder<'_, 'd> {
        Builder {
            storage: self,
            phase: Phase::Idle,
            tail: None,
            len: 0,
            declared: 0,
            retained: 0,
        }
    }
}

impl<'a, 'd> Builder<'a, 'd> {
    pub(in crate::protocol::parser) fn try_push(
        &mut self,
        slot: num::NonZero<u32>,
        value: parser::Kind,
    ) -> Result<(), Error> {
        let storage = self.storage;
        match self.tail {
            Some(tail) => {
                let Some(tail) = storage.tapes.append(tail, &value, &mut self.retained) else {
                    return Err(Error::Full);
                };
                self.tail = Some(tail);
            }
            None if self.len == 0 => match value {
                parser::Kind::Array(len) if len != 0 => {
                    if !self.acquire() {
                        return Err(Error::Blocked);
                    }
                    self.declared = len;
                }
                _ => return Ok(()),
            },
            None => {
                let Some(tail) = storage.tapes.first(&value, &mut self.retained) else {
                    return Err(Error::Full);
                };
                self.tail = Some(tail);
            }
        }
        self.len = slot.get();
        Ok(())
    }

    pub(in crate::protocol::parser) fn reset(&mut self) {
        *self = self.storage.builder();
    }

    fn acquire(&mut self) -> bool {
        match &self.phase {
            Phase::Idle => {
                let gate = self.storage;
                let remaining = gate.remaining.get();
                if remaining == 0 {
                    return false;
                }
                gate.remaining.set(remaining - 1);
            }
            Phase::Waiting(waiting) if !self.storage.resume(waiting) => return false,
            Phase::Waiting(_) => {}
            Phase::Held => return true,
        }
        self.phase = Phase::Held;
        true
    }

    pub(crate) fn wait<const ID: u8>(
        &mut self,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        target: ready::Target<'d>,
    ) -> Result<(), shared::Bounds> {
        let index = conn.index().into_usize();
        match &self.phase {
            Phase::Held => return Ok(()),
            Phase::Waiting(waiting)
                if waiting.slot.index() == index && waiting.target == target =>
            {
                return Ok(());
            }
            Phase::Idle | Phase::Waiting(_) => {}
        }
        let slot = self.storage.waiters.try_entry(index)?;
        if slot.get::<0>() != Some(target) {
            slot.push::<0>(target);
        }
        let next = Waiting { slot, target };
        if let Phase::Waiting(waiting) = mem::replace(&mut self.phase, Phase::Waiting(next)) {
            self.storage.cancel(waiting);
        }
        Ok(())
    }
}

impl Drop for Builder<'_, '_> {
    fn drop(&mut self) {
        self.storage.tapes.release(self.tail);
        let phase = mem::replace(&mut self.phase, Phase::Idle);
        match phase {
            Phase::Idle => {}
            Phase::Held => self.storage.release(),
            Phase::Waiting(waiting) => self.storage.cancel(waiting),
        }
    }
}

impl<'d> Storage<'d> {
    fn resume(&self, waiting: &Waiting<'_, 'd>) -> bool {
        let granted = waiting.slot.state();
        if granted.get() == Some(waiting.target) {
            granted.set(None);
            return true;
        }
        let remaining = self.remaining.get();
        if remaining == 0 {
            return false;
        }
        if waiting.slot.get::<0>() == Some(waiting.target) {
            waiting.slot.clear::<0>();
        }
        self.remaining.set(remaining - 1);
        true
    }

    fn cancel(&self, waiting: Waiting<'_, 'd>) {
        if waiting.slot.get::<0>() == Some(waiting.target) {
            waiting.slot.clear::<0>();
        }
        let granted = waiting.slot.state();
        if granted.get() == Some(waiting.target) {
            granted.set(None);
            self.release();
        }
    }
}

impl Storage<'_> {
    pub(in crate::protocol::parser) fn release(&self) {
        let Some((slot, target)) = self.waiters.queue::<0>().next() else {
            self.remaining.set(self.remaining.get().wrapping_add(1));
            return;
        };
        slot.state().set(Some(target));
        target.wake();
    }
}
