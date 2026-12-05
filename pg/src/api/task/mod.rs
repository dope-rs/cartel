use crate::{
    api::{
        self, request,
        traits::{self, Sealed},
    },
    port::{self, Instance, ready::targets::Route, replies, requests},
    reply::Error,
    schema::{self, groups},
};
use cartel_core::{
    deadline::{self, Start as _},
    reply::{order, recv::Accepted},
};
use dope::core::{
    client::Bound,
    driver::schedule::clock::timer,
    executor::task::{Fiber, context::Context, wait},
};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::pool::Span;
use std::{marker::PhantomData, pin::Pin, task::Poll};

mod due;
pub(crate) mod lease;
pub(crate) mod raw;

pub(crate) use due::Due;

struct Mode<const COPY: bool, const OPEN: bool>;

impl<const COPY: bool, const OPEN: bool> api::Sync for Mode<COPY, OPEN> {
    const BOUNDARY: requests::Boundary = if COPY {
        requests::Boundary::External
    } else if OPEN {
        requests::Boundary::Open
    } else {
        requests::Boundary::Close
    };
    const ACCEPTED: Accepted = if COPY {
        Accepted::Unit
    } else {
        Accepted::Payload
    };
}

enum Finishing {
    Opening,
    Response,
}

pub(in crate::api) struct Stream<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    D,
    T,
    const ID: u8,
    const COPY: bool,
    const OPEN: bool,
    B = Span,
> {
    port: &'port port::Port<'d, I, ID>,
    state: raw::Storage<'port, 'd, D, B, ID, COPY, OPEN>,
    _bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
    budget: Due<'d>,
    item: PhantomData<fn() -> T>,
}

impl<I: Instance, D, T, const ID: u8, const COPY: bool, const OPEN: bool, B> Sealed
    for Stream<'_, '_, '_, I, D, T, ID, COPY, OPEN, B>
{
}

impl<'app, 'port: 'app, 'd: 'port, I, D, T, const ID: u8, const OPEN: bool, B: api::Wire<'d>>
    traits::Stream<'d, ID> for Stream<'app, 'port, 'd, I, D, T, ID, false, OPEN, B>
where
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
    T: From<replies::Payload<'port, 'd>>,
{
    type Item = T;

    fn next(&mut self) -> impl Fiber<'d, Output = Result<Option<T>, Error<'d, ID>>> + '_ {
        Step::new(self.try_alarm(), self, ())
    }
}

impl<'app, 'port: 'app, 'd: 'port, I, D, T, const ID: u8, const COPY: bool, const OPEN: bool>
    Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN>
where
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
{
    pub(in crate::api) fn new(
        port: &'port port::Port<'d, I, ID>,
        bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
        stmt: request::Request<'_>,
        frame: impl api::Frame,
        clock: impl Into<Due<'d>>,
    ) -> Self {
        let encoded = stmt.encode(&port.requests.frames, frame);
        Self::encoded(port, bound, target, encoded, clock)
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I,
    D,
    T,
    const ID: u8,
    const COPY: bool,
    const OPEN: bool,
    B: api::Wire<'d>,
> Stream<'app, 'port, 'd, I, D, T, ID, COPY, OPEN, B>
where
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
{
    fn encoded(
        port: &'port port::Port<'d, I, ID>,
        bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
        frame: Result<NonEmpty<B>, crate::Error>,
        clock: impl Into<Due<'d>>,
    ) -> Self {
        Self {
            port,
            budget: clock.into(),
            state: raw::Storage::new(target, frame),
            _bound: bound,
            item: PhantomData,
        }
    }

    fn try_alarm(&self) -> Result<Option<timer::Alarm<'d>>, timer::Exhausted> {
        match self.state.phase() {
            raw::Phase::Failed => Ok(None),
            raw::Phase::Empty if !COPY => Ok(None),
            _ => self.port.deadline.reserve().map(Some),
        }
    }

    pub(in crate::api) fn typed<Q, GroupPath, ItemPath, F>(
        port: &'port port::Port<'d, I, ID>,
        bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
        params: Q::Params<'_>,
        frame: F,
        clock: impl Into<Due<'d>>,
    ) -> Self
    where
        Q: schema::TypedQuery,
        F: api::Frame<Body<'d, Q> = B>,
        <I::Queries as schema::QuerySet>::Groups: groups::List<(Q, GroupPath, ItemPath)>,
    {
        let encoded = api::Frame::typed::<Q, _, false>(frame, &port.requests.frames, params);
        Self::encoded(port, bound, target, encoded, clock)
    }

    fn receive<'target>(
        &mut self,
        alarm: &mut Result<Option<timer::Alarm<'d>>, timer::Exhausted>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<raw::Active<'_, raw::Storage<'port, 'd, D, B, ID, COPY, OPEN>>, Error<'d, ID>>>
    where
        'port: 'target,
    {
        let cause = match alarm {
            Ok(Some(timer)) => {
                if self
                    .budget
                    .poll_expired(timer, self.port.deadline, cx)
                    .is_pending()
                {
                    return self.state.admit(self.port, alarm, waiter, cx);
                }
                let phase = match self.state.phase() {
                    raw::Phase::Receiving => deadline::RequestPhase::Response,
                    _ => deadline::RequestPhase::Admission,
                };
                crate::Error::RequestTimeout(deadline::Elapsed::new(phase))
            }
            Err(error) => crate::Error::Deadline(*error),
            Ok(None) => return self.state.admit(self.port, alarm, waiter, cx),
        };
        waiter.unregister();
        if let Some(entry) = self.state.take() {
            let restart = if COPY {
                entry.terminal.retire();
                true
            } else {
                entry.terminal.retire_order(cx.region_token()) == order::State::Linked
            };
            if restart {
                self.port.shared.reconnect(entry.target, cause);
            }
        }
        *alarm = Ok(None);
        Poll::Ready(Err(cause.into()))
    }
}

impl<I: Instance, D, T, const ID: u8, const COPY: bool, const OPEN: bool, B> Drop
    for Stream<'_, '_, '_, I, D, T, ID, COPY, OPEN, B>
{
    fn drop(&mut self) {
        if let Some(entry) = self.state.take() {
            if COPY {
                self.port
                    .shared
                    .reconnect(entry.target, crate::Error::Closed);
            }
            entry.terminal.retire();
        }
    }
}

impl<'app, 'port: 'app, 'd: 'port, I, D, const ID: u8> traits::Sink<'d, ID>
    for Stream<'app, 'port, 'd, I, D, (), ID, true, false>
where
    I: Instance<Queries: 'd>,
    D: Route<'d, ID>,
{
    fn write<'a>(
        &'a mut self,
        chunk: &'a [u8],
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + 'a {
        Step::new(self.try_alarm(), self, chunk)
    }

    fn cancel(mut self) {
        if let Some(entry) = self.state.take() {
            entry.terminal.retire();
            self.port
                .shared
                .reconnect(entry.target, crate::Error::Closed);
        }
    }

    fn finish(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        Step::new(self.try_alarm(), self, Finishing::Opening)
    }
}

mod step;
use step::Step;
