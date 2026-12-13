use crate::{
    Error, Port, ReplyFailure,
    port::{Admitted, routes::slot::Slot},
    protocol::parser::frame::Reply,
};
use cartel_core::reply::recv::attach;
use dope_fiber::task::{context::Context, wait};
use o3::mem::credit::fair;
use std::pin::Pin;
use std::task::Poll;

#[derive(Default)]
pub(crate) struct Listen<'app, 's, 'd: 'app, const ID: u8> {
    pending: Option<Admitted<'app, 's, 'd, ID>>,
}

impl<const ID: u8> Drop for Listen<'_, '_, '_, ID> {
    fn drop(&mut self) {
        if let Some(reply) = self.pending.take() {
            reply.retire();
        }
    }
}

impl<'app, 's: 'app, 'd: 's, const ID: u8> Listen<'app, 's, 'd, ID> {
    pub(crate) fn poll(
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
                let lane = port.responses.lane(slot.key);
                let (io, issue) = cx.driver().regions_mut();
                let reply = match lane.try_register(io, issue, [], (None, None)) {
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
        let polled = reply.poll_node(cx.region_token(), Some(wake));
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
