use crate::{
    port::{
        Instance,
        ready::entries::Entry,
        replies,
        sessions::peers::Status,
    },
    protocol::{
        Reason,
        logic::{Session, State, drain},
    },
    reply::server::Diagnostic,
};
use cartel_core::reply::{order::Front, usage};
use dope::{
    core::driver::{self, route::KeyTag},
    manifold::client::{
        close, conn,
        session::response::{self, work},
    },
};
use o3::{
    base::Either,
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

    pub(super) fn blocked(report: Diagnostic<'d>) -> response::raw::Pending<Self> {
        response::raw::Pending::Blocked(Self(Kind::Diagnostic(MaybeUninit::new(report))))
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
        let payload = match &mut pending.get_mut().0 {
            Kind::Ready(status) => {
                match drain::try_settle::<false, _, ID>(port, id, native, driver, *status, work) {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(error) => native.fail(&port.shared, id, driver.region_token(), error),
                }
                pending.clear();
                return;
            }
            Kind::Row(row) => Either::Left(row),
            Kind::Diagnostic(report) => Either::Right(report),
        };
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
        // SAFETY: this continuation retains the Ready index from this native Port.
        let mut entry =
            Entry::from_source(unsafe { depot::raw::Proof::new((&port.shared, index)) });
        let mut queue = replies::Lane::new(port, id, entry, driver.region_token());
        let lane = queue.lane;
        let selected = queue.ordered();
        match payload {
            Either::Left(row) => {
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
            Either::Right(report) => {
                match selected.try_failure() {
                    Ok(slot) => {
                        'publish: {
                            // SAFETY: the private Diagnostic owns this initialized field.
                            let report = unsafe { slot::raw::Vacant::new(report).assume_init() };
                            let failure = match crate::port::raw::try_report(slot, lane, report) {
                                Ok(depth) => {
                                    entry.reindex(depth);
                                    None
                                }
                                Err((usage::Acquire::Backpressure(_), report)) => {
                                    drop(report.into_uninit());
                                    break 'publish;
                                }
                                Err((usage::Acquire::Capacity(cause), report)) => {
                                    drop(report);
                                    Some(cause)
                                }
                            };
                            // SAFETY: the diagnostic has been published or dropped in place.
                            unsafe { pending.release() };
                            if let Some(cause) = failure {
                                native.fail(
                                    &port.shared,
                                    id,
                                    driver.region_token(),
                                    crate::Error::ReplyCapacity(cause),
                                );
                            }
                            return;
                        }
                        pending.block();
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
