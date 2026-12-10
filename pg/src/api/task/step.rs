use crate::{
    api::{
        self,
        results::owned::Project,
        task::{self, Reservation, Stream},
    },
    port::{Instance, ready::targets::Route, replies},
    reply::Error,
};
use dope::core::executor::task::{Fiber, context::PollCall, wait};
use std::task::{Poll, ready};

#[pin_project::pin_project]
pub(super) struct Step<'target, 'd, S> {
    stream: S,
    deadline: Reservation<'d>,
    #[pin]
    waiter: wait::Waiter<'target, 'd>,
}

impl<'d, S> Step<'_, 'd, S> {
    pub(super) fn new(deadline: Reservation<'d>, stream: S) -> Self {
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
        if matches!(this.stream.state.phase(), task::sealed::Phase::Empty) {
            return Poll::Ready(Ok(None));
        }
        let (mut ready, wait) =
            ready!(this.stream.receive(this.deadline, this.waiter.as_ref(), cx))?;
        let (active, ()) = ready.parts();
        let wake = cx.completion();
        let result = match active
            .terminal
            .poll_stream::<Error<'d, ID>>(cx.region_token(), Some(wake))
        {
            Poll::Pending => return wait.pending(wake),
            Poll::Ready(Ok(Some(node))) => Ok(Some(T::from(replies::Payload::from_node(node)))),
            Poll::Ready(end) => {
                ready.take().2.into_inner().retire();
                end.map(|_row| None)
            }
        };
        *this.deadline = Ok(None);
        P::finish(Poll::Ready(result))
    }
}
