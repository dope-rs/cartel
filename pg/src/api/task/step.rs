use crate::{
    api::{
        self,
        results::owned::Project,
        task::{Reservation, Stream},
    },
    port::{Instance, ready::targets::Route, replies},
    reply::Error,
};
use dope_fiber::task::{Fiber, context::PollCall, wait};
use std::task::{Poll, ready};

#[pin_project::pin_project]
pub(super) struct Step<'target, 'd, S> {
    stream: S,
    deadline: Option<Reservation<'d>>,
    #[pin]
    waiter: wait::Waiter<'target, 'd>,
}

impl<'d, S> Step<'_, 'd, S> {
    pub(super) fn new(deadline: Option<Reservation<'d>>, stream: S) -> Self {
        Self {
            stream,
            deadline,
            waiter: wait::Waiter::new(),
        }
    }
}

impl<'borrow, 'port, 'd, I, D, T, P, V, const ID: u8, const CLOSE: bool, B: api::Wire<'d>> Fiber<'d>
    for Step<'borrow, 'd, &'borrow mut Stream<'_, 'port, 'd, I, D, (T, P), ID, CLOSE, B>>
where
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
    T: From<replies::Payload<'port, 'd>>,
    P: Project<Result<Option<T>, Error<'d, ID>>, Output = Result<Option<V>, Error<'d, ID>>>,
{
    type Output = Result<Option<V>, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let Some(alarm) = this.deadline.as_ref() else {
            return Poll::Ready(if this.stream.state.entry()?.is_none() {
                Ok(None)
            } else {
                Err(crate::Error::Closed.into())
            });
        };
        let (mut active, wait) = ready!(this.stream.receive(alarm, this.waiter.as_ref(), cx))?;
        let wake = cx.completion();
        let result = match active
            .terminal()
            .poll_stream::<Error<'d, ID>>(cx.region_token(), Some(wake))
        {
            Poll::Pending => return wait.pending(wake),
            Poll::Ready(Ok(Some(node))) => Ok(Some(T::from(replies::Payload::from_node(node)))),
            Poll::Ready(end) => {
                active.take().1.retire();
                end.map(|_row| None)
            }
        };
        *this.deadline = None;
        P::finish(Poll::Ready(result))
    }
}
