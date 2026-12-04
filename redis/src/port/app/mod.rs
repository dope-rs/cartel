use crate::Port;
use dope::manifold::client::{app::failure, close};

pub(crate) mod reply;

pub trait Root<'d, const ID: u8> {
    type Port;
    type Failure: failure::Mode;

    fn port(&self) -> &Self::Port;
    fn retired(&self, reason: close::Reason);
}

impl<'s, 'd, const ID: u8> Root<'d, ID> for Port<'s, 'd, ID> {
    type Port = Self;
    type Failure = failure::Controlled;

    fn port(&self) -> &Self {
        self
    }

    fn retired(&self, _: close::Reason) {
        self.activity.wake_all();
    }
}
