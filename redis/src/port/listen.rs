use crate::{
    Error, Port, ReplyFailure,
    port::{Admitted, routes::slot::Slot},
    protocol::parser::frame::Reply,
};
use cartel_core::reply::{
    self,
    recv::{attach, groups},
};
use dope::core::executor::task::{context::Context, wait};
use o3::mem::credit::fair;
use std::pin::Pin;
use std::task::Poll;

#[derive(Default)]
pub(crate) struct Listen<'app, 's, 'd: 'app> {
    pending: Option<Admitted<'app, 's, 'd>>,
}

impl Drop for Listen<'_, '_, '_> {
    fn drop(&mut self) {
        if let Some(reply) = self.pending.take() {
            reply.retire();
        }
    }
}

impl<'app, 's: 'app, 'd: 's> Listen<'app, 's, 'd> {
    pub(crate) fn poll<const ID: u8>(
        &mut self,
        port: &'app Port<'s, 'd, ID>,
        slot: &Slot<'app, 'd, ID>,
        waiter: Pin<&wait::Waiter<'app, 'd>>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<Reply<'s, 'app, 'd, ID>, ReplyFailure<'app, 'd, ID>>> {
        let wake = cx.completion();
        let reply = match self.pending.take() {
            Some(reply) => reply,
            None => {
                let Some(target) = slot.exclusive() else {
                    return Poll::Ready(Err(Error::Unavailable.into()));
                };
                let lane = port.lane(slot.connection());
                let (io, issue) = cx.driver().regions_mut();
                let admit = groups::raw::Registration::new(lane, issue);
                let reply = match admit.try_register(io, [], (None, None)) {
                    Ok(reply) => reply,
                    Err(
                        attach::Error::Full { .. }
                        | attach::Error::Capacity {
                            cause: fair::Cause::Exhausted { .. },
                            ..
                        },
                    ) => {
                        port.activity
                            .dispatch
                            .try_register(waiter, cx)
                            .map_err(Error::Wait)?;
                        return Poll::Pending;
                    }
                    Err(cause) => return Poll::Ready(Err(Error::Reply(cause).into())),
                };
                target.wake();
                reply
            }
        };
        let polled = reply::raw::Front::poll_node(&reply, cx.region_token(), Some(wake));
        let Poll::Ready::<Result<_, Error<'d, ID>>>(result) = polled else {
            self.pending = Some(reply);
            return Poll::Pending;
        };
        port.retire(reply, cx.region_token());
        Poll::Ready(match result {
            Ok(Some(value)) => Ok(Reply(value)),
            Ok(None) => Err(Error::ReplySlotEmpty.into()),
            Err(cause) => Err(ReplyFailure::Control(cause)),
        })
    }
}
