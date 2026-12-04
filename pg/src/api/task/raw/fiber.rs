use crate::{
    api::{
        self,
        results::{self, group::Collected},
        task,
    },
    port::{
        self, Instance,
        ready::targets::Route,
        replies::{self, groups},
    },
    reply::{Error, group::Ledger},
    schema,
};
use dope::core::executor::task::{Fiber, context::PollCall};
use o3::buffer::pool::Span;
use std::{
    ptr,
    task::{Poll, ready},
};

impl<
    'out,
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    T,
    const ID: u8,
    const N: usize,
    D: Route<'d, ID>,
> Fiber<'d> for task::raw::Group<'out, 'app, 'port, 'd, I, T, D, ID, N>
{
    type Output = api::Group<'out, 'port, 'd, T, N, ID>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        let elapsed = match ready!(this.as_mut().admit(cx)) {
            Ok(elapsed) => elapsed,
            Err(error) => {
                // SAFETY: admission consumed the failed phase. The output loan transfers exactly once.
                let place = unsafe { this.project().output.assume_init_read() };
                return Poll::Ready(Collected::empty(place).finish(
                    Ledger::empty(),
                    None,
                    Some(error),
                ));
            }
        };
        let this = this.project();
        let port = *this.port;
        let waiter = this.waiter.as_ref();
        let active = unsafe { &mut *this.value.active.receiving };
        let lane = active.terminal.lane();
        let cause = elapsed.map(crate::Error::RequestTimeout);
        let mut sync = if cause.is_some() {
            None
        } else {
            let wake = cx.completion();
            Some(
                ready!(active.terminal.poll_unit(cx.region_token(), Some(wake)))
                    .map_err(Error::from),
            )
        };
        let port::raw::Receiving {
            target: id,
            observer,
            terminal,
        } = active;
        let (terminal, commands) = unsafe { port::raw::split(terminal) };
        let [observer] = observer;
        let (token, state) = cx.driver().regions_mut();
        if sync.is_none()
            && let Poll::Ready(result) = terminal.poll_unit(token, None)
        {
            sync = Some(result.map_err(Error::from));
        }
        let pending = if sync.is_some() {
            terminal.retire();
            None
        } else {
            Some(terminal)
        };
        // SAFETY: no further poll can observe this output loan.
        let built = Collected::collect(unsafe { this.output.assume_init_read() }, commands, token);
        waiter.unregister();
        let notes = groups::Collector::snapshot(state, observer, lane);
        if let Some(terminal) = pending {
            terminal.retire();
        }
        let id = *id;
        // SAFETY: command and Sync ownership is discharged; this is the sole observer edge.
        let observer = unsafe { ptr::read(observer) };
        *this.phase = task::raw::Phase::Empty;
        let cause = match cause {
            Some(error) => {
                // SAFETY: timeout retains the initialized alarm until this original release point.
                unsafe { this.alarm.assume_init_drop() };
                groups::Collector::release(observer, lane);
                port.shared.reconnect(id, error);
                Some(Error::from(error))
            }
            None => {
                groups::Collector::release(observer, lane);
                // SAFETY: ordinary completion drops the alarm after its observer.
                unsafe { this.alarm.assume_init_drop() };
                None
            }
        };
        Poll::Ready(built.finish(notes, sync, cause))
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    D: Route<'d, ID>,
    T: schema::Row,
    B: api::Wire<'d>,
    const ID: u8,
> Fiber<'d> for task::raw::Single<'app, 'port, 'd, I, D, api::ExtractAll<T, ID>, false, ID, B>
{
    type Output = Result<results::Collection<'port, 'd, T>, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        ready!(this.as_mut().receive(cx))?;
        let this = this.project();
        let active = unsafe { &mut *this.value.active.receiving };
        let wake = cx.completion();
        let result = ready!(unsafe { active.terminal.poll_all(cx.region_token(), Some(wake)) });
        let result = match result {
            Ok(batch) => Ok(results::Collection::new(batch)),
            Err(cause) => Err(cause.into()),
        };
        *this.phase = task::raw::Phase::Empty;
        unsafe { this.alarm.assume_init_drop() };
        Poll::Ready(result)
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    D: Route<'d, ID>,
    T: results::First<'port, 'd>,
    B: api::Wire<'d>,
    const ID: u8,
> Fiber<'d>
    for task::raw::Single<
        'app,
        'port,
        'd,
        I,
        D,
        api::ExtractFirst<Result<T, Error<'d, ID>>>,
        false,
        ID,
        B,
    >
{
    type Output = Result<T, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        ready!(this.as_mut().receive(cx))?;
        let this = this.project();
        let active = unsafe { &mut *this.value.active.receiving };
        let wake = cx.completion();
        let result = match ready!(
            active
                .terminal
                .poll_first::<Error<'d, ID>>(cx.region_token(), Some(wake),)
        ) {
            Ok(node) => T::from_first(node.map(replies::Payload::from_node)).map_err(Into::into),
            Err(error) => Err(error),
        };
        let entry = unsafe { ptr::read(&active.terminal) };
        entry.retire();
        *this.phase = task::raw::Phase::Empty;
        unsafe { this.alarm.assume_init_drop() };
        Poll::Ready(result)
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    D: Route<'d, ID>,
    B: api::Wire<'d>,
    const ID: u8,
    const REQUIRED: bool,
> Fiber<'d>
    for task::raw::Single<'app, 'port, 'd, I, D, api::ExtractUnit<ID, REQUIRED>, false, ID, B>
{
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        ready!(this.as_mut().receive(cx))?;
        let this = this.project();
        let active = unsafe { &mut *this.value.active.receiving };
        let wake = cx.completion();
        let result =
            ready!(active.terminal.poll_unit(cx.region_token(), Some(wake),)).map_err(Into::into);
        let entry = unsafe { ptr::read(&active.terminal) };
        entry.retire();
        *this.phase = task::raw::Phase::Empty;
        unsafe { this.alarm.assume_init_drop() };
        Poll::Ready(result)
    }
}

impl<
    'app,
    'port: 'app,
    'd: 'port,
    I: Instance,
    D: Route<'d, ID>,
    G: port::raw::Start<'port, 'd, ID, I::Policy, D>,
    const ID: u8,
> Fiber<'d> for task::raw::Single<'app, 'port, 'd, I, D, api::ExtractUnit<ID>, true, ID, Span, G>
{
    type Output = Result<G, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        ready!(this.as_mut().receive(cx))?;
        let this = this.project();
        let active = unsafe { &mut *this.value.active.receiving };
        let wake = cx.completion();
        let result: Result<(), Error<'d, ID>> =
            ready!(active.terminal.poll_unit(cx.region_token(), Some(wake),)).map_err(Into::into);
        let port = *this.port;
        let target = active.target;
        let entry = unsafe { ptr::read(&active.terminal) };
        entry.retire();
        *this.phase = task::raw::Phase::Empty;
        unsafe { this.alarm.assume_init_drop() };
        Poll::Ready(match result {
            Ok(()) => Ok(target),
            Err(error) => {
                if G::BEGIN {
                    target.abort(port, crate::Error::Closed);
                }
                Err(error)
            }
        })
    }
}
