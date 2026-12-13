use crate::{
    api::{
        self,
        results::owned::Project,
        traits::{self, Sealed},
    },
    port::{self, Instance, ready::targets::Route, replies, requests},
    reply::Error,
    schema,
};
use cartel_core::{
    deadline::{self, Start as _},
    reply::{order, recv::Accepted},
};
use dope::core::{
    client::Bound,
    driver::{
        route::KeyTag,
        schedule::{
            clock::{self, timer},
            ready::wake::Address,
        },
    },
};
use dope::manifold::{client::conn, network::conn::egress::NonEmpty};
use dope_fiber::task::{Fiber, context::Context, wait};
use o3::{base::Either, buffer::pool::Span};
use sealed::storage::{Active, Storage};
use std::{marker::PhantomData, pin::Pin, task::Poll};

mod due;
pub(crate) mod lease;
pub mod sealed;

pub(crate) use due::Due;

type Reservation<'d> = Result<timer::Alarm<'d>, timer::Exhausted>;

struct Wait<'a, 'd>(&'a timer::Alarm<'d>, clock::Deadline<'d>);

impl<'d> Wait<'_, 'd> {
    fn pending<T>(self, wake: Address<'d>) -> Poll<T> {
        self.0.arm_once(self.1, wake);
        Poll::Pending
    }
}

type Encoded<D, B, M> = (D, B, PhantomData<fn() -> M>);
type Reply<'p, 'd, const ID: u8> = port::Receiving<'p, 'd, conn::Id<'d, KeyTag<ID>>, 0, ID>;

type Receive<'stream, 'alarm, 'port, 'd, D, B, const ID: u8, M> = Poll<
    Result<
        (
            Active<'stream, Encoded<D, B, M>, Reply<'port, 'd, ID>, ()>,
            Wait<'alarm, 'd>,
        ),
        Error<'d, ID>,
    >,
>;

struct Mode<const CLOSE: bool>;

impl<const CLOSE: bool> traits::Sync for Mode<CLOSE> {
    const BOUNDARY: requests::Boundary = if CLOSE {
        requests::Boundary::Close
    } else {
        requests::Boundary::Open
    };
    const ACCEPTED: Accepted = Accepted::Payload;
}

pub(crate) struct Stream<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    D,
    T,
    const ID: u8,
    const CLOSE: bool,
    B = NonEmpty<Span>,
> {
    port: &'port port::Port<'d, I, ID>,
    state: Storage<Encoded<D, B, Mode<CLOSE>>, Reply<'port, 'd, ID>, ()>,
    _bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
    budget: Due<'d>,
    item: PhantomData<fn() -> T>,
}

impl<I: Instance, D, T, const ID: u8, const CLOSE: bool, B> Sealed
    for Stream<'_, '_, '_, I, D, T, ID, CLOSE, B>
{
}

impl<'port, 'd, I, D, T, P, V, const ID: u8, const CLOSE: bool, B: api::Wire<'d>>
    traits::Stream<'d, ID> for Stream<'_, 'port, 'd, I, D, (T, P), ID, CLOSE, B>
where
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
    T: From<replies::Payload<'port, 'd>>,
    P: Project<Result<Option<T>, Error<'d, ID>>, Output = Result<Option<V>, Error<'d, ID>>>,
{
    type Item = V;

    fn next(&mut self) -> impl Fiber<'d, Output = Result<Option<V>, Error<'d, ID>>> + '_ {
        let alarm = self
            .state
            .phase()
            .map(|_phase| self.port.deadline.reserve());
        Step::new(alarm, self)
    }
}

impl<'app, 'port, 'd, I, D, T, const ID: u8, const CLOSE: bool, B: api::Wire<'d>>
    Stream<'app, 'port, 'd, I, D, T, ID, CLOSE, B>
where
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
{
    fn encoded(
        port: &'port port::Port<'d, I, ID>,
        bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
        frame: Result<B, crate::Error>,
        clock: impl Into<Due<'d>>,
    ) -> Self {
        Self {
            port,
            budget: clock.into(),
            state: match frame {
                Ok(frame) => Storage::encoded((target, frame, PhantomData), ()),
                Err(error) => Storage::failed(error),
            },
            _bound: bound,
            item: PhantomData,
        }
    }

    pub(crate) fn typed<Q, S>(
        client: api::Client<'app, 'port, 'd, I, ID, D, S>,
        params: Q::Params<'_>,
    ) -> Self
    where
        Q: schema::TypedQuery,
        S: api::Input<'d, Frame: api::Frame<Body<'d, Q, CLOSE> = B>>,
    {
        let port = client.port;
        let (frame, clock) = client.input.into_parts(port.deadline);
        let encoded = api::Frame::typed::<Q, I, CLOSE>(frame, &port.requests.frames, params);
        Self::encoded(port, client.bound, client.target, encoded, clock)
    }

    fn receive<'target, 'alarm>(
        &mut self,
        alarm: &'alarm Reservation<'d>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
        cx: &mut Context<'_, 'd>,
    ) -> Receive<'_, 'alarm, 'port, 'd, D, B, ID, Mode<CLOSE>>
    where
        'port: 'target,
    {
        let port = self.port;
        let failure = match alarm {
            Ok(timer) => 'budget: {
                let now = cx.driver().driver_ref().clock().now();
                let due = match self.budget {
                    Due::Elapsed => break 'budget None,
                    Due::Armed(due) => due,
                    Due::Fresh => {
                        let due = now.clamp_add(port.deadline.window);
                        self.budget = Due::Armed(due);
                        due
                    }
                };
                if !due.is_due(now) {
                    let wait = Wait(timer, due);
                    return match self.state.admit::<_, false>(port, cx, waiter) {
                        Poll::Ready(entry) => Poll::Ready(Ok((entry?.0, wait))),
                        Poll::Pending => wait.pending(cx.completion()),
                    };
                }
                self.budget = Due::Elapsed;
                None
            }
            Err(error) => Some(crate::Error::Deadline(*error)),
        };
        waiter.unregister();
        let entry = match self.state.select()? {
            Either::Left(encoded) => {
                drop(encoded.0.withdraw());
                None
            }
            Either::Right(active) => Some(active.take()),
        };
        let cause = failure.unwrap_or_else(|| {
            let phase = if entry.is_some() {
                deadline::RequestPhase::Response
            } else {
                deadline::RequestPhase::Admission
            };
            crate::Error::RequestTimeout(deadline::Elapsed::new(phase))
        });
        if let Some((target, terminal, ())) = entry
            && terminal.retire_order(cx.region_token()) == order::State::Linked
        {
            port.shared.reconnect::<false>(target, cause);
        }
        Poll::Ready(Err(cause.into()))
    }
}

impl<I: Instance, D, T, const ID: u8, const CLOSE: bool, B> Drop
    for Stream<'_, '_, '_, I, D, T, ID, CLOSE, B>
{
    fn drop(&mut self) {
        if let Some(active) = self.state.received() {
            active.take().1.retire();
        }
    }
}

mod step;
use step::Step;
