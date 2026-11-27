use crate::{api, catalogs};
use api::stmt;
use std::{cell, mem, ops::ControlFlow};

pub(super) struct Phase<'local, 'd: 'local, I: catalogs::Catalog> {
    pub(super) state: cell::UnsafeCell<api::State<'local, 'd, I>>,
    pub(super) borrow: cell::Cell<Borrow>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum Borrow {
    Vacant,
    Borrowed,
    Closed,
    Closing,
    Released,
    Retiring,
}

impl Borrow {
    pub(super) const fn is_borrowed(self) -> bool {
        matches!(self, Self::Borrowed | Self::Closing)
    }

    pub(super) const fn returned(self) -> Self {
        match self {
            Self::Vacant | Self::Borrowed => Self::Vacant,
            Self::Closed | Self::Closing => Self::Closed,
            Self::Released | Self::Retiring => self,
        }
    }

    const fn stopped(self) -> Self {
        match self {
            Self::Vacant | Self::Closed => Self::Closed,
            Self::Borrowed | Self::Closing => Self::Closing,
            Self::Released | Self::Retiring => self,
        }
    }
}

impl<'local, 'd: 'local, I: catalogs::Catalog> Phase<'local, 'd, I> {
    pub(super) fn new(state: api::State<'local, 'd, I>) -> Self {
        Self {
            state: cell::UnsafeCell::new(state),
            borrow: cell::Cell::new(Borrow::Vacant),
        }
    }

    pub(super) fn progress<const STOPPING: bool>(&self) -> ControlFlow<()> {
        let borrow = self.borrow.get();
        if borrow.is_borrowed() {
            return ControlFlow::Continue(());
        }
        // SAFETY: this admitted phase excludes mutable client state access.
        let state = unsafe { &*self.state.get() };
        match borrow {
            Borrow::Released if STOPPING => ControlFlow::Break(()),
            Borrow::Retiring => match state.inventory() {
                stmt::Inventory::Populated if STOPPING => ControlFlow::Break(()),
                stmt::Inventory::Empty | stmt::Inventory::Populated => ControlFlow::Continue(()),
            },
            _ => state.progress(),
        }
    }

    pub(super) fn stop(&self) {
        self.borrow.set(self.borrow.get().stopped());
    }

    pub(super) fn released(&mut self) {
        if !matches!(self.borrow.get(), Borrow::Released | Borrow::Retiring) {
            self.borrow.set(Borrow::Released);
            self.state.get_mut().shutdown();
        }
    }

    pub(super) fn force(&mut self) {
        self.borrow.set(Borrow::Retiring);
        self.state.get_mut().force();
    }
}

const _: () = assert!(mem::size_of::<Borrow>() == 1);
