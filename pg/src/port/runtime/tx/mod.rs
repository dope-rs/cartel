use crate::{port::pool::access, protocol::runtime::ready};
use dope_fiber::{context, wait};
use std::{pin, task::Poll};

pub(crate) mod poll;

impl<'d, const ID: u8, P: ready::Policy> super::Shared<'d, ID, P> {
    pub(crate) fn held(
        &self,
        id: access::Transaction<'d, ID>,
    ) -> Option<ready::Entry<'_, 'd, ID, P>> {
        let entry = self.entry(id.conn.index().into_usize())?;
        (entry.slot().access(id.conn) == Some(access::State::Held(id.generation))).then_some(entry)
    }

    #[inline]
    pub(crate) fn poll_settled<'target>(
        &'target self,
        target: access::Transaction<'d, ID>,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: pin::Pin<&context::Context<'_, 'd>>,
    ) -> Poll<Result<poll::Disposition, wait::Error<'d>>> {
        if let Some(entry) = self.entry(target.conn.index().into_usize()) {
            match entry.slot().access(target.conn) {
                Some(
                    access::State::Reserved(current)
                    | access::State::Held(current)
                    | access::State::Finalizing(current),
                ) if current == target.generation => {
                    entry.try_register(target, waiter, ctx)?;
                    return Poll::Pending;
                }
                Some(_) => return Poll::Ready(Ok(poll::Disposition::Reusable)),
                None => {}
            }
        }
        Poll::Ready(Ok(poll::Disposition::Lost))
    }
}

impl<'d, I: crate::port::Instance, const ID: u8>
    crate::port::Port<'d, I, ID>
{
    pub(crate) fn poll_idle<'target>(
        &'target self,
        target: access::Transaction<'d, ID>,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        mut cx: pin::Pin<&mut context::Context<'_, 'd>>,
    ) -> Poll<Result<(), crate::reply::Error<'d, ID>>> {
        let entry = self.shared.held(target).ok_or(crate::Error::Closed)?;
        if entry.slot().settled()
            && self
                .lane(target.conn.lane())
                .depth(cx.as_mut().region_token())
                .get()
                == 0
        {
            return Poll::Ready(Ok(()));
        }
        entry
            .try_register(target, waiter, cx.as_ref())
            .map_err(crate::reply::Error::Wait)?;
        Poll::Pending
    }
}
