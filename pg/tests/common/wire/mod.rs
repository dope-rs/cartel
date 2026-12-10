pub mod auth;
pub mod checked;
pub mod prepare;
pub mod queries;

use dope::{
    core::driver::route,
    manifold::network::wire::{self, failure, open, receive},
};
use std::cell::Cell;

pub struct Counted;

impl wire::Spec for Counted {
    type Connection<'d, ID: route::Identity + 'd> = ();
    type Storage<ID: route::Identity> = ();
    type Binding<'d, ID: route::Identity + 'd> = ();
    type Runtime<'w, 'd: 'w, ID: route::Identity + 'w> = &'w Cell<usize>;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;
    type Bootstrap = ();
    type Receive = receive::Transparent;
}

impl<'w, 'd: 'w, ID: route::Identity + 'w> open::Runtime<'w, 'd, Counted, ID> for &'w Cell<usize> {
    fn try_open(&mut self) -> Result<Option<((), ())>, open::Error<'w, Counted>> {
        self.set(self.get() + 1);
        Ok(Some(((), ())))
    }
}
