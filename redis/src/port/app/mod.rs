use dope::manifold::client::{app::failure, close};

pub(crate) mod reply;

pub trait Root<'d, const ID: u8> {
    type Port;
    type Failure: failure::Mode;

    fn port(&self) -> &Self::Port;
    fn retired(&self, reason: close::Reason);
}
