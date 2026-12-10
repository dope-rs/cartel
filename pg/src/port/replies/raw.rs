use crate::port::{
    Orders,
    replies::{Kind, Tag, groups},
};
use cartel_core::reply::order;
use dope::core::driver::schedule::{clock::timer::Alarm, ready::wake::Waker};
use o3::depot::{self, arena::pool};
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

pub(in crate::port) fn settle<'s, 'd>(
    mut removed: order::raw::Removed<'_, 's, 'd, Tag<'d>>,
    lane: Orders<'s, 'd>,
) -> order::Depth {
    if let Some(tag) = removed.take_tag() {
        release(tag.kind, lane);
    }
    removed.into()
}

pub(super) fn release<'d>(kind: Kind<'d>, lane: Orders<'_, 'd>) {
    match kind {
        Kind::Sync(edge) => {
            use groups::raw::{Collector, Owner};
            // SAFETY: this exact Sync transfers its live counted edge to its original Access.
            unsafe { Collector::release(Owner(pool::raw::Shared::from_raw(edge)), lane) };
        }
        Kind::Each(node) | Kind::EachRequired(node) => {
            // SAFETY: the receiver synchronously unlinks this pinned notice before cancellation.
            unsafe { Notice::publish(node) };
        }
        _ => {}
    }
}

impl<'d> Notice<'d> {
    pub(crate) fn node(inbox: Pin<&Inbox<'d>>) -> depot::raw::Entry<Self> {
        depot::raw::Entry::new(Self {
            target: NonNull::from(inbox.get_ref()),
            alarm: Cell::new(None),
        })
    }

    /// # Safety
    /// The batch must keep the notice, inbox and receiving alarm pinned and live until
    /// this tag settles, or synchronously detach the notice before releasing its receiver.
    pub(crate) unsafe fn watch(
        tag: &mut Tag<'d>,
        node: Pin<&depot::raw::Entry<Self>>,
        alarm: &Alarm<'d>,
    ) {
        node.value().alarm.set(Some(NonNull::from(alarm)));
        let notice = NonNull::from(node.get_ref());
        match tag.kind {
            Kind::Ready => tag.kind = Kind::Each(notice),
            Kind::Required => tag.kind = Kind::EachRequired(notice),
            _ => {}
        }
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
        if let Some(alarm) = notice.alarm.get()
            && unsafe { alarm.as_ref() }.poll_clear().is_pending()
        {
            notice.alarm.set(None);
        }
        let inbox = unsafe { notice.target.as_ref() };
        unsafe { inbox.ready.push_back(node) };
        if let Some(wake) = inbox.wake.take() {
            wake.wake();
        }
    }
}
