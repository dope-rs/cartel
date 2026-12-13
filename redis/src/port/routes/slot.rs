use std::ops;

use dope::core::driver::{route, schedule::ready};
use dope::manifold::client::conn;

use crate::{
    Port,
    port::{
        Key,
        routes::{Access, Closing, Conn, State},
    },
};

pub(crate) struct Slot<'a, 'd, const ID: u8> {
    pub(crate) key: Key<'d, ID>,
    pub(in crate::port) conn: &'a Conn<'d, ID>,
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
        let (id, ready) = self.binding.current()?;
        (id == self.id).then_some((self.phase.get(), ready))
    }

    pub(crate) fn exclusive(&self) -> Option<ready::Target<'d>> {
        let (phase, ready) = self.live()?;
        matches!(
            phase,
            State::Exclusive
                | State::Pending
                | State::Session
                | State::Subscribing
                | State::Subscribed
        )
        .then_some(ready)
    }

    pub(crate) fn ready(&self, port: &Port<'_, 'd, ID>, access: Access) {
        if access == Access::Released {
            self.phase.set(State::Shared);
        }
        port.routes.conns.push_if_idle(().into(), self.key);
        port.activity.wake_all();
    }

    pub(crate) fn release<const FINISHED: bool>(&self, port: &Port<'_, 'd, ID>) {
        let Some((phase, ready)) = self.live() else {
            return;
        };
        match (phase, FINISHED) {
            (State::Exclusive, _) | (State::Pending, true) => {
                self.phase.set(State::Released);
                port.responses.lane(self.key).activate();
                port.routes.conns.push_if_idle(().into(), self.key);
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
}

impl<'d, const ID: u8> ops::Deref for Slot<'_, 'd, ID> {
    type Target = Conn<'d, ID>;

    fn deref(&self) -> &Self::Target {
        self.conn
    }
}
