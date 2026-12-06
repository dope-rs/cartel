use dope::core::driver::schedule::{clock::timer::Alarm, ready::wake::Waker};
use o3::depot;
use std::{cell::Cell, marker::PhantomPinned, pin::Pin, ptr::NonNull};

#[derive(Default)]
pub(crate) struct Inbox<'d> {
    pub(crate) ready: depot::raw::Links<Notice<'d>>,
    pub(crate) wake: Cell<Option<Waker<'d>>>,
    _pin: PhantomPinned,
}

pub(crate) struct Notice<'d> {
    target: NonNull<Inbox<'d>>,
    alarm: Cell<Option<NonNull<Alarm<'d>>>>,
}

impl<'d> Notice<'d> {
    pub(crate) fn node(inbox: Pin<&Inbox<'d>>) -> depot::raw::Entry<Self> {
        depot::raw::Entry::new(Self {
            target: NonNull::from(inbox.get_ref()),
            alarm: Cell::new(None),
        })
    }

    pub(crate) fn bind(
        node: Pin<&depot::raw::Entry<Self>>,
        alarm: &Alarm<'d>,
    ) -> NonNull<depot::raw::Entry<Self>> {
        node.value().alarm.set(Some(NonNull::from(alarm)));
        NonNull::from(node.get_ref())
    }

    pub(crate) fn is_late(&self) -> bool {
        self.alarm.get().is_some()
    }

    /// # Safety
    /// The popped tag owns this watch. Its node, inbox and receiving alarm remain stationary
    /// until this call or synchronous detachment. The node is unlinked from admission.
    pub(crate) unsafe fn publish(node: NonNull<depot::raw::Entry<Self>>) {
        let node = unsafe { Pin::new_unchecked(node.as_ref()) };
        let notice = node.value();
        let Some(alarm) = notice.alarm.get() else {
            unreachable!("watch")
        };
        if unsafe { alarm.as_ref() }.poll_clear().is_pending() {
            notice.alarm.set(None);
        }
        let inbox = unsafe { notice.target.as_ref() };
        unsafe { inbox.ready.push_back(node) };
        if let Some(wake) = inbox.wake.take() {
            wake.wake();
        }
    }
}
