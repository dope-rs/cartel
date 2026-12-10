use std::ops;

use dope::core::driver::{route, schedule::ready};
use dope::manifold::client::conn;

use crate::{
    Port,
    port::{
        Entry,
        routes::{Access, Closing, Conn, State},
        sealed,
    },
};

pub(crate) struct Slot<'a, 'd, const ID: u8> {
    pub(in crate::port) slot: Entry<'a, 'd, ID>,
    pub(in crate::port) id: conn::Id<'d, route::KeyTag<ID>>,
}

impl<'d, const ID: u8> Slot<'_, 'd, ID> {
    pub(crate) fn isolate(&self) {
        self.phase.set(State::Session);
    }

    pub(crate) fn pending(&self) {
        match self.phase.get() {
            State::Exclusive => self.phase.set(State::Pending),
            State::Pending => self.phase.set(State::Session),
            _ => {}
        }
    }

    pub(crate) fn settle(&self, dirty: bool) {
        if matches!(self.live(), Some((State::Pending, _))) {
            self.phase.set(if dirty {
                State::Session
            } else {
                State::Exclusive
            });
        }
    }

    pub(crate) fn subscribe(&self) -> Result<(), crate::Error<'d, ID>> {
        let Some((State::Exclusive, _)) = self.live() else {
            return Err(crate::Error::Unavailable);
        };
        self.phase.set(State::Subscribing);
        Ok(())
    }

    pub(crate) fn subscribed(&self) {
        self.phase.set(State::Subscribed);
    }

    pub(crate) fn is_listening(&self) -> bool {
        matches!(self.live(), Some((State::Subscribed, _)))
    }

    pub(super) fn live(&self) -> Option<(State, ready::Target<'d>)> {
        let (phase, bound) = sealed::live(self)?;
        (bound.connection == self.id).then_some((phase, bound.ready))
    }

    pub(crate) fn exclusive(&self) -> Option<ready::Target<'d>> {
        let (phase, bound) = sealed::live(self)?;
        (matches!(
            phase,
            State::Exclusive
                | State::Pending
                | State::Session
                | State::Subscribing
                | State::Subscribed
        ) && bound.connection == self.id)
            .then_some(bound.ready)
    }

    pub(crate) fn ready(&self, port: &Port<'_, 'd, ID>, access: Access) {
        if access == Access::Released {
            self.phase.set(State::Shared);
        }
        self.schedule();
        port.activity.wake_all();
    }

    pub(crate) fn release<const FINISHED: bool>(&self, port: &Port<'_, 'd, ID>) {
        let Some((phase, ready)) = self.live() else {
            return;
        };
        match (phase, FINISHED) {
            (State::Exclusive, _) | (State::Pending, true) => {
                self.phase.set(State::Released);
                port.lane(self.id).activate();
                self.schedule();
            }
            (State::Pending | State::Session | State::Subscribing | State::Subscribed, _) => {
                port.routes.close_active(self, Closing::Cancel, ready);
            }
            _ => return,
        }
        port.activity.wake_all();
    }

    pub(crate) const fn connection(&self) -> conn::Id<'d, route::KeyTag<ID>> {
        self.id
    }

    pub(super) fn schedule(&self) {
        if !self.slot.is_linked::<0>() {
            self.slot.push::<0>(());
        }
    }
}

impl<'d, const ID: u8> ops::Deref for Slot<'_, 'd, ID> {
    type Target = Conn<'d, ID>;

    fn deref(&self) -> &Self::Target {
        self.slot.state()
    }
}
