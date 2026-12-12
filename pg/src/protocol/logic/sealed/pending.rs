use crate::{
    port::{self, Instance, replies, sessions::peers::Status},
    protocol::{
        Reason,
        logic::{Session, State, drain::try_settle},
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
    buffer::{self, hold, hold::limits, resident},
    mem::slot,
};
use std::{mem::MaybeUninit, ptr};

/// Linear response continuation held in the connection until publication.
#[doc(hidden)]
#[repr(transparent)]
pub struct Pending<'d>(Kind<'d>);

#[repr(u8)]
enum Kind<'d> {
    Row(Stored<crate::ReplyRow<'d>>),
    Diagnostic(Stored<Diagnostic<resident::State<'d>>>),
    Ready(Status),
}

#[repr(transparent)]
struct Stored<T>(MaybeUninit<T>);

impl<T> Drop for Stored<T> {
    fn drop(&mut self) {
        // SAFETY: only an initialized payload becomes a live pending owner.
        unsafe { self.0.assume_init_drop() };
    }
}

impl<'d> Pending<'d> {
    pub(in crate::protocol::logic) fn ready(
        pending: &mut response::raw::Pending<Self>,
        status: Status,
    ) {
        *pending = response::raw::Pending::Ready(Self(Kind::Ready(status)));
    }

    pub(super) fn try_retain<S: hold::raw::Retain<'d> + ?Sized>(
        pending: &mut response::raw::Pending<Self>,
        payload: buffer::View<'_, S>,
        budget: &resident::Budget<'d, S::Payer>,
        logical: u32,
        headroom: limits::Bound,
    ) -> Result<(), hold::Error> {
        let owner = pending
            .clear()
            .write(Self(Kind::Row(Stored(MaybeUninit::uninit()))));
        // SAFETY: this active Row's transparent storage follows its repr(u8) tag
        // at Row alignment, and the enclosing Idle slot has no destructor.
        let row = unsafe {
            &mut *ptr::from_mut(owner)
                .cast::<u8>()
                .add(align_of::<crate::ReplyRow<'d>>())
                .cast()
        };
        replies::Row::try_retain::<_, false, _>(
            slot::Vacant::new(row),
            payload,
            budget,
            logical,
            headroom,
        )?
        .detach();
        unsafe { pending.assume_block() };
        Ok(())
    }

    pub(in crate::protocol::logic) fn blocked(
        report: Diagnostic<resident::State<'d>>,
    ) -> response::raw::Pending<Self> {
        response::raw::Pending::Blocked(Self(Kind::Diagnostic(Stored(MaybeUninit::new(report)))))
    }
}

impl<'port, 'd: 'port, I: Instance, const ID: u8>
    response::Resume<'d, Session<'port, 'd, I, ID>, State<'port, 'd, I, ID>, KeyTag<ID>>
    for Pending<'d>
{
    fn resume<A: work::Admission>(
        mut pending: response::raw::Ready<'_, Self>,
        app: &mut Session<'port, 'd, I, ID>,
        native: &mut State<'port, 'd, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        work: &mut A,
        _: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        let port = app.port;
        let fields = match &mut pending.get_mut().0 {
            Kind::Row(row) => Either::Left(row),
            Kind::Diagnostic(report) => Either::Right(report),
            Kind::Ready(status) => {
                let entry = native.entry();
                match try_settle::<false, _, ID>(port, id, entry, native, driver, *status, work) {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(error) => native.fail(&port.shared, id, driver.region_token(), error),
                }
                return pending.clear();
            }
        };
        if work.admit().is_pending() {
            return;
        }
        let Some(entry) = native.entry() else {
            native.fail(
                &port.shared,
                id,
                driver.region_token(),
                crate::Error::Protocol(Reason::RowUnknown),
            );
            return pending.clear();
        };
        let mut queue = replies::Lane::new(port, id, entry, driver.region_token());
        let lane = queue.lane;
        let mut selected = queue.ordered();
        'blocked: {
            let cause = 'published: {
                match fields {
                    Either::Left(row) => {
                        // SAFETY: this Ready owns the initialized row in its original slot.
                        let row =
                            unsafe { slot::raw::Init::assume_init(slot::Vacant::new(&mut row.0)) };
                        let (error, row) = match selected.try_push(row) {
                            Ok(())
                            | Err(usage::InsertError::Front {
                                front: Front::Detached,
                                ..
                            }) => {
                                break 'published None;
                            }
                            Err(usage::InsertError::Backpressure { value, .. }) => {
                                value.into_uninit();
                                break 'blocked;
                            }
                            Err(usage::InsertError::Front { front, value }) => {
                                (crate::Error::ReplyFront(front), value)
                            }
                            Err(usage::InsertError::Capacity { cause, value }) => {
                                (crate::Error::ReplyCapacity(cause), value)
                            }
                        };
                        native.fail(&port.shared, id, driver.region_token(), error);
                        drop(row);
                    }
                    Either::Right(report) => {
                        // SAFETY: this Ready owns the initialized diagnostic in its original slot.
                        let report = unsafe {
                            slot::raw::Init::assume_init(slot::Vacant::new(&mut report.0))
                        };
                        match selected.try_failure() {
                            Ok(slot) => match port::raw::try_report(slot, lane, report) {
                                Ok(depth) => queue.reindex(depth),
                                Err((usage::Acquire::Backpressure(_), report)) => {
                                    report.into_uninit();
                                    break 'blocked;
                                }
                                Err((usage::Acquire::Capacity(cause), report)) => {
                                    drop(report);
                                    break 'published Some(cause);
                                }
                            },
                            Err(Front::Detached) => {
                                let depth = replies::Tag::complete(selected, lane);
                                queue.reindex(depth);
                            }
                            Err(front) => native.fail(
                                &port.shared,
                                id,
                                driver.region_token(),
                                crate::Error::ReplyFront(front),
                            ),
                        }
                    }
                }
                None
            };
            // SAFETY: publication or in-place Drop consumed the only live field.
            unsafe { pending.release() };
            if let Some(cause) = cause {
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
}
