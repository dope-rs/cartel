use crate::{
    port::{
        Instance,
        ready::{self, entries::Entry},
        replies,
        sessions::peers::Status,
    },
    protocol::{
        Reason,
        logic::{Session, State, drain},
    },
    reply::server::Diagnostic,
};
use cartel_core::reply::{self, order::Front, usage};
use dope::{
    core::driver::{self, route::KeyTag},
    manifold::client::{
        close, conn,
        session::response::{self, work},
    },
};
use o3::{
    buffer::{self, hold, resident},
    depot,
    mem::slot,
};
use std::{
    mem::{self, MaybeUninit},
    ptr,
};

/// Linear response continuation moved into the connector connection slot.
#[doc(hidden)]
#[repr(transparent)]
pub struct Pending<'d>(Kind<'d>);

#[repr(u8)]
enum Kind<'d> {
    Row(MaybeUninit<replies::Row<'d>>),
    Diagnostic(MaybeUninit<Diagnostic<'d>>),
    Ready(Status),
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        match &mut self.0 {
            Kind::Row(row) => {
                // SAFETY: the private constructor initialized this still-owned field.
                unsafe { row.assume_init_drop() };
            }
            Kind::Diagnostic(report) => {
                // SAFETY: the private constructor initialized this still-owned field.
                unsafe { report.assume_init_drop() };
            }
            Kind::Ready(_) => {}
        }
    }
}

impl<'d> Pending<'d> {
    pub(super) fn ready(pending: &mut response::raw::Pending<Self>, status: Status) {
        *pending = response::raw::Pending::Ready(Self(Kind::Ready(status)));
    }

    pub(super) fn try_retain<S>(
        place: &mut MaybeUninit<Self>,
        payload: buffer::View<'_, S>,
        budget: &resident::Budget<'d>,
        logical: u32,
        headroom: usize,
    ) -> Result<(), hold::Error>
    where
        S: hold::raw::Retain<'d> + ?Sized,
    {
        let value = place.write(Self(Kind::Row(MaybeUninit::uninit())));
        // SAFETY: transparent Self contains the Row variant just installed.
        // Its repr(u8) payload follows the byte tag at Row's alignment.
        // This exclusive borrow names its actual MaybeUninit field.
        let row = unsafe {
            &mut *ptr::from_mut(value)
                .cast::<u8>()
                .add(mem::align_of::<replies::Row<'d>>())
                .cast::<MaybeUninit<replies::Row<'d>>>()
        };
        replies::Row::try_retain::<_, false>(row, payload, budget, logical, headroom)
    }

    pub(super) fn try_publish<'port, P: ready::Policy, const ID: u8>(
        pending: &mut response::raw::Pending<Self>,
        mut entry: Entry<'_, 'd, ID, P>,
        lane: reply::raw::Lane<
            'port,
            'd,
            replies::Row<'d>,
            usage::Counted,
            replies::ReplyFailure<'d>,
            replies::Tag<'d>,
        >,
        slot: reply::raw::Failure<'_, 'port, 'd, replies::ReplyFailure<'d>, replies::Tag<'d>>,
        report: Diagnostic<'d>,
    ) -> Result<(), crate::Error> {
        let amount = usage::Footprint::footprint(&report);
        // SAFETY: this Open entry retains the original lane. Server uses
        // the exact same diagnostic footprint as this admission.
        let (lease, order, end, signal) = match unsafe { slot.try_reserve(amount) } {
            Ok(admitted) => admitted,
            Err(usage::Acquire::Backpressure(_)) => {
                *pending = response::raw::Pending::Blocked(Self(Kind::Diagnostic(
                    MaybeUninit::new(report),
                )));
                return Ok(());
            }
            Err(usage::Acquire::Capacity(cause)) => {
                return Err(crate::Error::ReplyCapacity(cause));
            }
        };
        // SAFETY: the value has exactly the footprint held by this lease.
        unsafe { end.fail(replies::ReplyFailure::Server(report), *lease.item()) };
        let _ = lease.into_parts();
        entry.reindex(replies::Tag::settle(order.completed(signal), lane));
        Ok(())
    }
}

impl<'port, 'd: 'port, I: Instance, const ID: u8>
    response::Resume<'d, Session<'port, 'd, I, ID>, State<I>, KeyTag<ID>> for Pending<'d>
{
    fn resume<A: work::Admission>(
        mut pending: response::raw::Ready<'_, Self>,
        app: &mut Session<'port, 'd, I, ID>,
        native: &mut State<I>,
        id: conn::Id<'d, KeyTag<ID>>,
        work: &mut A,
        _: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        let port = app.port;
        let current = pending.get_mut();
        match &mut current.0 {
            Kind::Ready(status) => {
                match drain::try_settle::<false, _, ID>(port, id, native, driver, *status, work) {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(error) => native.fail(&port.shared, id, driver.region_token(), error),
                }
                pending.clear();
            }
            Kind::Row(row) => {
                if work.admit().is_pending() {
                    return;
                }
                let Some(index) = native.entry() else {
                    native.fail(
                        &port.shared,
                        id,
                        driver.region_token(),
                        crate::Error::Protocol(Reason::RowUnknown),
                    );
                    pending.clear();
                    return;
                };
                // SAFETY: this continuation retains the same native Port's Ready index.
                let entry =
                    Entry::from_source(unsafe { depot::raw::Proof::new((&port.shared, index)) });
                let mut queue = replies::Lane::new(port, id, entry, driver.region_token());
                let selected = queue.ordered();
                'insert: {
                    // SAFETY: this private Row variant owns this one initialized field.
                    let row = unsafe { slot::raw::Vacant::new(row).assume_init() };
                    match selected.try_insert(row) {
                        Ok(()) => {}
                        Err(usage::InsertError::Front {
                            front: Front::Detached,
                            value,
                        }) => drop(value),
                        Err(usage::InsertError::Backpressure { value, .. }) => {
                            drop(value.into_uninit());
                            break 'insert;
                        }
                        Err(usage::InsertError::Capacity { value, cause }) => {
                            native.fail(
                                &port.shared,
                                id,
                                driver.region_token(),
                                crate::Error::ReplyCapacity(cause),
                            );
                            drop(value);
                        }
                        Err(usage::InsertError::Front { front, value }) => {
                            native.fail(
                                &port.shared,
                                id,
                                driver.region_token(),
                                crate::Error::ReplyFront(front),
                            );
                            drop(value);
                        }
                    }
                    // SAFETY: the sole Row field was consumed; no reference into it remains.
                    unsafe { pending.release() };
                    return;
                }
                pending.block();
            }
            Kind::Diagnostic(report) => {
                if work.admit().is_pending() {
                    return;
                }
                let Some(index) = native.entry() else {
                    native.fail(
                        &port.shared,
                        id,
                        driver.region_token(),
                        crate::Error::Protocol(Reason::RowUnknown),
                    );
                    pending.clear();
                    return;
                };
                // SAFETY: this continuation retains the same native Port's Ready index.
                let mut entry =
                    Entry::from_source(unsafe { depot::raw::Proof::new((&port.shared, index)) });
                let mut queue = replies::Lane::new(port, id, entry, driver.region_token());
                let lane = queue.lane;
                let selected = queue.ordered();
                match selected.try_failure() {
                    Ok(slot) => {
                        // SAFETY: the private Diagnostic variant owns this initialized field.
                        let report = unsafe { slot::raw::Vacant::new(report).assume_init() };
                        let amount = usage::Footprint::footprint(&*report);
                        // SAFETY: this Open end admits the same unchanged diagnostic.
                        let cause = match unsafe { slot.try_reserve(amount) } {
                            Ok((lease, order, end, signal)) => {
                                // SAFETY: this exact field supplied the admitted diagnostic footprint.
                                unsafe {
                                    end.fail(
                                        replies::ReplyFailure::Server(report.into_inner()),
                                        *lease.item(),
                                    )
                                };
                                let _ = lease.into_parts();
                                entry.reindex(replies::Tag::settle(order.completed(signal), lane));
                                // SAFETY: the sole diagnostic field was moved to its final end.
                                unsafe { pending.release() };
                                return;
                            }
                            Err(usage::Acquire::Backpressure(_)) => {
                                drop(report.into_uninit());
                                pending.block();
                                return;
                            }
                            Err(usage::Acquire::Capacity(cause)) => cause,
                        };
                        drop(report);
                        // SAFETY: the sole diagnostic field was consumed.
                        unsafe { pending.release() };
                        native.fail(
                            &port.shared,
                            id,
                            driver.region_token(),
                            crate::Error::ReplyCapacity(cause),
                        );
                    }
                    Err(Front::Detached) => {
                        queue.complete();
                        pending.clear();
                    }
                    Err(front) => {
                        native.fail(
                            &port.shared,
                            id,
                            driver.region_token(),
                            crate::Error::ReplyFront(front),
                        );
                        pending.clear();
                    }
                }
            }
        }
    }
}
