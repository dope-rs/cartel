use crate::{
    api::{
        self,
        results::{group, owned::Project},
        task::sealed::{Group, Single},
    },
    port::{self, Instance, ready::targets::Route, replies::groups},
    reply::Error,
};
use dope::manifold::network::conn::egress::NonEmpty;
use dope_fiber::task::{Fiber, context::PollCall};
use o3::{base::cell::region, buffer::pool::Span};
use std::task::{Poll, ready};

impl<'out, 'port, 'd, I: Instance, T, const ID: u8, const N: usize, D: Route<'d, ID>> Fiber<'d>
    for Group<'out, '_, 'port, 'd, I, T, D, ID, N>
{
    type Output = api::Group<'out, 'port, 'd, T, N, ID>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = *this.port;
        let waiter = this.waiter.as_ref();
        region::Seed::scope(this.state, |seed, request| {
            let (mut active, elapsed) = match ready!(request.admit::<_, false>(port, cx, waiter)) {
                Ok(admitted) => admitted,
                Err(error) => {
                    return Poll::Ready(Err(group::Failure::reject(this.output, seed, error)));
                }
            };
            let terminal = active.terminal();
            let wake = elapsed.is_none().then(|| cx.completion());
            let sync = match terminal.poll_unit(cx.region_token(), wake) {
                Poll::Ready(result) => Some(result.map_err(Error::from)),
                Poll::Pending if elapsed.is_some() => None,
                Poll::Pending => return Poll::Pending,
            };
            let (id, Some(observer), group) = active.group() else {
                unreachable!("observer")
            };
            let (token, state) = cx.driver().regions_mut();
            let built = group::Collected::collect(this.output, seed, group, token, sync.is_some());
            let notes = groups::Collector::snapshot(state, observer, &port.responses);
            active.collected();
            let cause = elapsed.map(|elapsed| {
                let error = crate::Error::RequestTimeout(elapsed);
                port.shared.reconnect::<false>(id, error);
                Error::from(error)
            });
            Poll::Ready(built.finish(notes, sync, cause))
        })
    }
}

impl<
    'port,
    'd,
    I: Instance,
    D: Route<'d, ID>,
    B: api::Wire<'d>,
    const ID: u8,
    X: port::Read<'port, 'd, ID>,
    K: Project<Result<X::Output, Error<'d, ID>>>,
> Fiber<'d> for Single<'_, 'port, 'd, I, D, X, false, ID, B, K>
{
    type Output = K::Output;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let waiter = this.waiter.as_ref();
        let reply = match ready!(Self::receive::<false>(this.state, this.port, cx, waiter)) {
            Ok(active) => X::read(active, cx),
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
    G: port::Start<'port, 'd, ID, I::Policy, D>,
    const ID: u8,
> Fiber<'d> for Single<'_, 'port, 'd, I, D, api::ExtractUnit, true, ID, NonEmpty<Span>, (), G>
{
    type Output = Result<G, Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = *this.port;
        let waiter = this.waiter.as_ref();
        let mut active = ready!(Self::receive::<false>(this.state, port, cx, waiter))?;
        let wake = cx.completion();
        let terminal = active.complete();
        let result: Result<(), Error<'d, ID>> =
            ready!(terminal.poll_unit(cx.region_token(), Some(wake))).map_err(Into::into);
        let (target, terminal, alarm) = active.0.take();
        terminal.retire();
        drop(alarm);
        Poll::Ready(match result {
            Ok(()) => Ok(target),
            Err(error) => {
                if G::BEGIN {
                    target.abort::<false>(port, crate::Error::Closed);
                }
                Err(error)
            }
        })
    }
}
