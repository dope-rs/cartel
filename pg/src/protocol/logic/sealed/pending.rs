use crate::{
    port::{Instance, replies, sessions::peers::Status},
    protocol::{
        Reason,
        logic::{Session, State, drain::try_settle},
    },
};
use cartel_core::reply::{input::Record as _, order::Front, usage};
use dope::{
    core::driver::{self, route::KeyTag},
    manifold::client::{
        close, conn,
        session::response::{self, work},
    },
};
use o3::{
    buffer::{self, hold},
    mem::slot,
};
use std::{mem::MaybeUninit, task::Poll};

/// Linear response continuation held in the connection until publication.
#[doc(hidden)]
#[repr(transparent)]
pub struct Pending<'d>(Kind<'d>);

#[repr(u8)]
enum Kind<'d> {
    Row(crate::ReplyRow<'d>),
    Diagnostic(replies::ReplyFailure<'d>),
    Ready(Status),
}

impl<'d> Pending<'d> {
    pub(in crate::protocol::logic) fn ready(pending: &mut response::Pending<Self>, status: Status) {
        *pending = response::Pending::Value(Poll::Ready(()), Self(Kind::Ready(status)));
    }

    pub(super) fn try_retain<S: buffer::raw::Source + hold::raw::Retain<'d>>(
        pending: &mut response::Pending<Self>,
        frame: super::Frame<'_, 'd, S, false>,
    ) -> Result<(), hold::Error> {
        let mut storage = MaybeUninit::uninit();
        let row = frame.try_write(slot::Vacant::new(&mut storage))?;
        *pending = response::Pending::Value(Poll::Pending, Self(Kind::Row(row.into_inner())));
        Ok(())
    }

    pub(in crate::protocol::logic) fn blocked(
        report: replies::ReplyFailure<'d>,
    ) -> response::Pending<Self> {
        response::Pending::Value(Poll::Pending, Self(Kind::Diagnostic(report)))
    }
}

impl<'port, 'd: 'port, I: Instance, const ID: u8>
    response::Resume<'d, Session<'port, 'd, I, ID>, State<'port, 'd, I, ID>, KeyTag<ID>>
    for Pending<'d>
{
    fn resume<A: work::Admission>(
        mut pending: response::Ready<'_, Self>,
        app: &mut Session<'port, 'd, I, ID>,
        native: &mut State<'port, 'd, I, ID>,
        id: conn::Id<'d, KeyTag<ID>>,
        work: &mut A,
        _: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        let port = app.port;
        if let Kind::Ready(status) = pending.get_mut().0 {
            let entry = native.entry();
            match try_settle::<false, _, ID>(port, entry, native, driver, status, work) {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => native.fail(&port.shared, id, driver.region_token(), error),
            }
            return pending.clear();
        }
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
        let mut queue = replies::Lane::new(port, entry, driver.region_token());
        let mut selected = queue.ordered();
        let (Self(fields), pending) = pending.take();
        match fields {
            Kind::Row(row) => {
                let (error, row) = match selected.try_push(row) {
                    Ok(())
                    | Err(usage::InsertError::Front {
                        front: Front::Detached,
                        ..
                    }) => return,
                    Err(usage::InsertError::Backpressure { value, .. }) => {
                        *pending = response::Pending::Value(Poll::Pending, Self(Kind::Row(value)));
                        return;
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
            Kind::Diagnostic(report) => {
                let error = 'publish: {
                    let depth = match selected.try_failure() {
                        Ok(slot) => match slot.try_fail(report) {
                            Ok(removed) => replies::settle(removed, port),
                            Err((report, usage::Acquire::Backpressure(_))) => {
                                *pending = Self::blocked(report);
                                return;
                            }
                            Err((report, usage::Acquire::Capacity(cause))) => {
                                drop(report);
                                break 'publish crate::Error::ReplyCapacity(cause);
                            }
                        },
                        Err(Front::Detached) => replies::Tag::complete(selected, port),
                        Err(front) => break 'publish crate::Error::ReplyFront(front),
                    };
                    return queue.reindex(depth);
                };
                native.fail(&port.shared, id, driver.region_token(), error);
            }
            Kind::Ready(_) => unreachable!("status"),
        }
    }
}
