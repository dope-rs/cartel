use crate::{
    api::{
        self,
        results::{group, owned::Project},
        task::sealed::{Group, Phase, Query, Single},
    },
    port::{self, Instance, ready::targets::Route, replies::groups},
    reply::Error,
};
use dope::core::executor::task::{Fiber, context::PollCall};
use o3::buffer::pool::Span;
use std::{
    ptr,
    task::{Poll, ready},
};

impl<'out, 'port, 'd, I: Instance, T, const ID: u8, const N: usize, D: Route<'d, ID>> Fiber<'d>
    for Group<'out, '_, 'port, 'd, I, T, D, ID, N>
{
    type Output = api::Group<'out, 'port, 'd, T, N, ID>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        let elapsed = match ready!(this.as_mut().admit::<false>(cx)) {
            Ok(elapsed) => elapsed,
            Err(error) => {
                // SAFETY: admission consumed the failed phase. The output loan transfers exactly once.
                return Poll::Ready(Err(unsafe {
                    group::raw::Collected::reject(this.project().output, error)
                }));
            }
        };
        let this = this.project();
        let port = *this.port;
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
        let built = unsafe { group::raw::Collected::collect(this.output, commands, token) };
        // SAFETY: the terminal and observer come from the same received registration.
        let notes = unsafe { groups::raw::Collector::snapshot(state, observer, lane) };
        if let Some(terminal) = pending {
            terminal.retire();
        }
        let id = *id;
        // SAFETY: command and Sync ownership is discharged; this is the sole observer edge.
        let observer = unsafe { ptr::read(observer) };
        *this.phase = Phase::Empty;
        let cause = match cause {
            Some(error) => {
                // SAFETY: timeout retains the initialized alarm until this original release point.
                unsafe { this.alarm.assume_init_drop() };
                unsafe { groups::raw::Collector::release(observer, lane) };
                port.shared.reconnect(id, error);
                Some(Error::from(error))
            }
            None => {
                unsafe { groups::raw::Collector::release(observer, lane) };
                // SAFETY: ordinary completion drops the alarm after its observer.
                unsafe { this.alarm.assume_init_drop() };
                None
            }
        };
        Poll::Ready(built.finish(notes, sync, cause))
    }
}

impl<
    'port,
    'd,
    I: Instance,
    D: Route<'d, ID>,
    B: api::Wire<'d>,
    const ID: u8,
    X: port::raw::Read<'port, 'd>,
    K: Project<Result<X::Output, Error<'d, ID>>>,
> Fiber<'d> for Single<'_, 'port, 'd, I, D, X, false, ID, B, K>
{
    type Output = K::Output;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        let reply = match ready!(this.as_mut().receive::<false>(cx)) {
            Ok(()) => Query::read(this, cx),
            Err(error) => Poll::Ready(Err(error)),
        };
        K::finish(reply)
    }
}

impl<
    'port,
    'd,
    I: Instance,
    D: Route<'d, ID>,
    G: port::raw::Start<'port, 'd, ID, I::Policy, D>,
    const ID: u8,
> Fiber<'d> for Single<'_, 'port, 'd, I, D, api::ExtractUnit, true, ID, Span, (), G>
{
    type Output = Result<G, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (mut this, cx) = call.into_parts();
        ready!(this.as_mut().receive::<false>(cx))?;
        let this = this.project();
        let active = unsafe { &mut *this.value.active.receiving };
        let wake = cx.completion();
        let result: Result<(), Error<'d, ID>> =
            ready!(active.terminal.poll_unit(cx.region_token(), Some(wake),)).map_err(Into::into);
        let port = *this.port;
        let target = active.target;
        let entry = unsafe { ptr::read(&active.terminal) };
        entry.retire();
        *this.phase = Phase::Empty;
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
