use crate::{
    api::{
        self,
        task::{self, Finishing, Stream},
    },
    port::{Instance, ready::targets::Route, replies, requests},
    protocol::encode,
    reply::Error,
};
use dope::{
    core::{
        driver::schedule::clock::timer,
        executor::task::{Fiber, context::PollCall, wait},
    },
    manifold::network::conn::egress::NonEmpty,
};
use o3::buffer::write::{self, SpareExt as _};
use std::{
    mem::MaybeUninit,
    task::{Poll, ready},
};

#[pin_project::pin_project]
pub(super) struct Step<'target, 'd, S, A = ()> {
    stream: S,
    action: A,
    deadline: Result<Option<timer::Alarm<'d>>, timer::Exhausted>,
    #[pin]
    waiter: wait::Waiter<'target, 'd>,
}

impl<'target, 'd, S, A> Step<'target, 'd, S, A> {
    pub(super) fn new(
        deadline: Result<Option<timer::Alarm<'d>>, timer::Exhausted>,
        stream: S,
        action: A,
    ) -> Self {
        Self {
            stream,
            action,
            deadline,
            waiter: wait::Waiter::new(),
        }
    }
}

impl<
    'borrow,
    'app,
    'port: 'app + 'borrow,
    'd: 'port,
    I,
    D,
    T,
    const ID: u8,
    const OPEN: bool,
    B: api::Wire<'d>,
> Fiber<'d> for Step<'borrow, 'd, &'borrow mut Stream<'app, 'port, 'd, I, D, T, ID, false, OPEN, B>>
where
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
    T: From<replies::Payload<'port, 'd>>,
{
    type Output = Result<Option<T>, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        if matches!(this.stream.state.phase(), task::raw::Phase::Empty) {
            return Poll::Ready(Ok(None));
        }
        let ready = ready!(this.stream.receive(this.deadline, this.waiter.as_ref(), cx))?;
        let active = ready.entry();
        let wake = cx.completion();
        let result = match ready!(
            active
                .terminal
                .poll_stream::<Error<'d, ID>>(cx.region_token(), Some(wake),)
        ) {
            Ok(Some(node)) => {
                let item = T::from(replies::Payload::from_node(node));
                *this.deadline = Ok(None);
                return Poll::Ready(Ok(Some(item)));
            }
            Ok(None) => Ok(None),
            Err(error) => Err(error),
        };
        ready.take().terminal.retire();
        *this.deadline = Ok(None);
        Poll::Ready(result)
    }
}

impl<'borrow, 'app, 'port: 'app + 'borrow, 'd: 'port, I, D, const ID: u8> Fiber<'d>
    for Step<
        'borrow,
        'd,
        &'borrow mut Stream<'app, 'port, 'd, I, D, (), ID, true, false>,
        &'borrow [u8],
    >
where
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
{
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = this.stream.port;
        let ready = ready!(this.stream.receive(this.deadline, this.waiter.as_ref(), cx))?;
        let active = ready.entry();
        let result = 'write: {
            use o3::mem::slot;
            if let Poll::Ready(outcome) = active.terminal.poll_unit(cx.region_token(), None) {
                let outcome: Result<(), Error<'d, ID>> = outcome.map_err(Error::from);
                let entry = ready.take();
                entry.terminal.retire();
                port.shared.reconnect(entry.target, crate::Error::Closed);
                break 'write match outcome {
                    Err(error) => Err(error),
                    Ok(()) => Err(crate::Error::Closed.into()),
                };
            }
            if let Err(error) = port.shared.failure().map_or(Ok(()), Err) {
                break 'write Err(error);
            }
            let mut span = match requests::try_acquire(&port.requests.frames) {
                Ok(span) => span,
                Err(error) => break 'write Err(error.into()),
            };
            let mut writer = encode::Writer(span.spare());
            let encoded = writer.copy_data(this.action);
            write::Commit::commit(writer.0);
            if let Err(error) = encoded {
                break 'write Err(crate::Error::from(error).into());
            }
            let mut storage = MaybeUninit::uninit();
            let frame = match NonEmpty::try_new(span) {
                Ok(frame) => slot::raw::Vacant::new(&mut storage).insert(frame),
                Err(rejected) => {
                    break 'write Err(crate::Error::RequestLoad(rejected.discard()).into());
                }
            };
            break 'write port
                .requests
                .try_enqueue(&port.shared, active.target, frame, cx.region_token())
                .map_err(Error::from);
        };
        *this.deadline = Ok(None);
        Poll::Ready(result)
    }
}

impl<'app, 'port: 'app, 'd: 'port, I, D, const ID: u8> Fiber<'d>
    for Step<'app, 'd, Stream<'app, 'port, 'd, I, D, (), ID, true, false>, Finishing>
where
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
{
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = this.stream.port;
        let ready = ready!(this.stream.receive(this.deadline, this.waiter.as_ref(), cx))?;
        let active = ready.entry();
        let result = 'finish: {
            let wake = cx.completion();
            if let Poll::Ready(outcome) = active.terminal.poll_unit(cx.region_token(), Some(wake)) {
                let outcome: Result<(), Error<'d, ID>> = outcome.map_err(Error::from);
                let entry = ready.take();
                entry.terminal.retire();
                if matches!(*this.action, Finishing::Opening) {
                    port.shared.reconnect(entry.target, crate::Error::Closed);
                }
                break 'finish outcome;
            }
            if matches!(*this.action, Finishing::Opening) {
                if let Err(error) = port.shared.failure().map_or(Ok(()), Err) {
                    break 'finish Err(error);
                }
                if let Err(error) =
                    port.requests
                        .try_sync(&port.shared, active.target, cx.region_token())
                {
                    break 'finish Err(error.into());
                }
                *this.action = Finishing::Response;
            }
            return Poll::Pending;
        };
        *this.deadline = Ok(None);
        Poll::Ready(result)
    }
}
