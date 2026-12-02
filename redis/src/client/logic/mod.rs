use cartel_core::{frame::Buffer, reply::order::Cutoff};
use dope::{
    core::{Errno, driver, driver::route},
    manifold::{
        client::{
            app::{self, connect::Full, failure, request},
            attempt::{self, ConnectFault},
            close::{self, Request as _},
            conn, open as opening, session,
        },
        network::{connection::egress, wire},
    },
};
use driver::schedule::{self, app::Work, clock};
use o3::base::{cell::region, time::Positive};

use crate::{
    Port,
    client::{
        self,
        connect::{Endpoint, Mailbox},
        ops::scripts::Invocation,
        settings::init::{Plan, Step},
    },
    port,
    protocol::{self, Phase},
};
pub(crate) mod init;
pub(crate) mod reply;

pub trait Root<'d, const ID: u8> {
    type Port;
    type Failure: failure::Mode;

    fn port(&self) -> &Self::Port;
    fn retired(&self, reason: close::Reason);
}

impl<'s, 'd, const ID: u8> Root<'d, ID> for Port<'s, 'd, ID> {
    type Port = Self;
    type Failure = failure::Controlled;

    fn port(&self) -> &Self {
        self
    }

    fn retired(&self, _: close::Reason) {
        self.activity.wake_all();
    }
}

impl<
    'w,
    'r,
    's,
    'd: 'w,
    P: 'r,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Application<'w, 'd, W, route::KeyTag<ID>> for Plan<I, EXPECTED, COUNT, &'r P>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    type ConnState = protocol::ConnState;
    type Continuation = app::resume::Retained;
    type Receipt = (Option<Step>, Cutoff);
    type Connect = Full;
    type Failure = P::Failure;
    type Send = Buffer;
    type Requests = request::Enabled;

    fn receipt(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &Self::ConnState,
        region: &region::Token<region::Identity<'d>>,
    ) -> Self::Receipt {
        let step = match state.phase() {
            Phase::Init(step) => Some(step),
            _ => None,
        };
        let cutoff = self
            .root
            .port()
            .responses(id)
            .map_or(Cutoff::EMPTY, |lane| lane.cutoff(region));
        (step, cutoff)
    }

    fn received(
        &mut self,
        (step, cutoff): Self::Receipt,
        has_prefix: bool,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &mut Self::ConnState,
        _: &conn::Closing,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        state.received(step, has_prefix);
        self.root
            .port()
            .received(id, cutoff, has_prefix, driver.region_token());
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, route::KeyTag<ID>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.root.port().activity.wake_send();
    }

    fn flush(
        &mut self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &mut Self::ConnState,
        close: &conn::Closing,
        _: schedule::ready::Target<'d>,
        queue: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
        input: session::Input,
        _: &W::Connection<'w, route::KeyTag<ID>>,
    ) {
        let port = self.root.port();
        if let Phase::Advance(step) = state.phase() {
            self.advance(port, step, input, id, state, close, queue, driver);
            return;
        }
        if matches!(state.phase(), Phase::Unsolicited) {
            if matches!(input, session::Input::Partial)
                && matches!(close.status(), conn::CloseStatus::Open)
            {
                port.fail_reply(
                    client::Failure::UnexpectedResponse,
                    id,
                    state,
                    close,
                    driver,
                );
            }
            return;
        }
        match port.try_input(id, input) {
            Ok(()) => port.activity.wake_send(),
            Err(cause) => port.fail_reply(cause, id, state, close, driver),
        }
    }

    fn cancel(
        &mut self,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.root.port().activity.wake_send();
    }

    fn transmit_failed(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        failure: conn::Transmit,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        self.root
            .port()
            .fail(id, client::Failure::Transmit(failure), &mut regions.0);
        None
    }

    fn io_fail(
        &mut self,
        error: Errno,
        id: conn::Id<'d, route::KeyTag<ID>>,
        _: &mut Self::ConnState,
        _: &impl close::Request,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        self.root
            .port()
            .fail(id, client::Failure::Receive(error), driver.region_token());
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, route::KeyTag<ID>, Self>,
        _: &mut Self::ConnState,
        reason: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.root.port().routes.retire(proof);
        self.root.retired(*reason);
    }

    fn quarantine(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.root.port().quarantine(id, reason, &mut regions.0);
    }

    fn clear_send(
        &mut self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        _: &Self::ConnState,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.root.port().clear_send(id, work, driver.region_token())
    }

    fn clear_recv(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.root.port().clear_recv(id, work, driver.region_token())
    }

    fn fence(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        _: &Self::ConnState,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        use cartel_core::reply::order::Depth;

        match self.root.port().responses(id) {
            Some(reps) if reps.depth(region) != Depth::ZERO => app::Fence::Pending,
            Some(_) | None => app::Fence::Ready,
        }
    }

    fn park(
        &mut self,
        work: Work<'_, 'd>,
        region: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let port = self.root.port();
        if let Some(_released) = port.maintain(work, &mut region.0) {
            port.activity.wake_all();
        }
        port.activity.flush(work);
    }

    fn shutdown(&mut self) {
        self.root.port().activity.wake_all();
    }

    fn progress(
        &self,
        _: &region::Token<region::Identity<'d>>,
        _clock: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> std::ops::ControlFlow<()> {
        use cartel_core::reply::Work;

        let port = self.root.port();
        match port.work() {
            Work::Pending => std::ops::ControlFlow::Break(()),
            Work::Idle if port.activity.is_pending() => std::ops::ControlFlow::Break(()),
            Work::Idle => std::ops::ControlFlow::Continue(()),
        }
    }

    fn inbound(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &Self::ConnState,
        base: Positive,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        use cartel_core::reply::order::Depth;

        match state.phase() {
            Phase::Init(_) | Phase::Advance(_) | Phase::Unsolicited => app::Inbound::Awaiting(base),
            Phase::Offline | Phase::Ready => match self.root.port().responses(id) {
                Some(reps) if reps.depth(region) != Depth::ZERO => app::Inbound::Awaiting(base),
                Some(_) | None => app::Inbound::Quiescent,
            },
        }
    }
}

impl<
    'w,
    'r: 'w,
    's,
    'd: 'w,
    P: 'r,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Requests<'w, 'd, W, route::KeyTag<ID>> for Plan<I, EXPECTED, COUNT, &'r P>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, route::KeyTag<ID>, Self, W>,
        reqs: &mut request::Requests<'_, '_, 'd, Self::Send, route::KeyTag<ID>>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let port = self.root.port();
        let token = reqs.connection();
        let Err(cause) = port.drain(reqs) else {
            return;
        };
        reqs.close(close::Directive::cut_retry(cause.close_reason()));
        port.fail(token, cause, reqs.region());
    }
}

impl<
    'w,
    'r,
    's,
    'd: 'w,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Connected<'w, 'd, W, route::KeyTag<ID>> for Plan<I, EXPECTED, COUNT, &'r Port<'s, 'd, ID>>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
{
    fn register(&self, entry: &conn::Activation<'_, 'd, route::KeyTag<ID>>) -> app::Admission {
        let port = self.root;
        match port.activate(entry) {
            Ok(()) => app::Admission::Attached,
            Err(reason) => {
                port.activity
                    .record_stop(port::Stop::Closed(reason.reason()));
                app::Admission::Rejected(reason)
            }
        }
    }

    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, route::KeyTag<ID>>,
        state: &mut Self::ConnState,
        close: &conn::Closing,
        queue: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, _) = activation.into_parts();
        self.start(
            self.root,
            lifetime.connection(),
            state,
            close,
            queue,
            driver,
        );
    }
}

impl<
    'w,
    'r,
    's,
    'd: 'w,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Exhausted<'w, 'd, W, route::KeyTag<ID>> for Plan<I, EXPECTED, COUNT, &'r Port<'s, 'd, ID>>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, route::KeyTag<ID>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let port = self.root;
        port.activity.record_stop(port::Stop::Exhausted {
            key: key.id(),
            cause,
        });
    }
}

impl<
    'w,
    'r,
    's,
    'd: 'w,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Connected<'w, 'd, W, route::KeyTag<ID>, &'r Mailbox<'d, ID>>
    for Plan<I, EXPECTED, COUNT, &'r Endpoint<'s, 'd, ID>>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
{
    fn register(
        &self,
        entry: &conn::Activation<'_, 'd, route::KeyTag<ID>, &'r Mailbox<'d, ID>>,
    ) -> app::Admission {
        let port = &self.root.port;
        match port.activate(entry) {
            Ok(()) => app::Admission::Attached,
            Err(reason) => {
                port.activity
                    .record_stop(port::Stop::Closed(reason.reason()));
                if let Ok(((), Some(waiter))) = entry.completion().try_settle(Ok(())) {
                    waiter.wake();
                }
                app::Admission::Rejected(reason)
            }
        }
    }

    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, route::KeyTag<ID>, &'r Mailbox<'d, ID>>,
        state: &mut Self::ConnState,
        close: &conn::Closing,
        queue: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let (key, _, lifetime, _) = activation.into_parts();
        self.start(
            &self.root.port,
            lifetime.connection(),
            state,
            close,
            queue,
            driver,
        );
        if let Ok(((), Some(waiter))) = key.try_settle(Ok(())) {
            waiter.wake();
        }
    }
}

impl<
    'w,
    'r,
    's,
    'd: 'w,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Exhausted<'w, 'd, W, route::KeyTag<ID>, &'r Mailbox<'d, ID>>
    for Plan<I, EXPECTED, COUNT, &'r Endpoint<'s, 'd, ID>>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, route::KeyTag<ID>, &'r Mailbox<'d, ID>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let port = &self.root.port;
        port.activity.record_stop(port::Stop::Exhausted {
            key: key.id(),
            cause,
        });
        if let Ok(((), Some(waiter))) = key.try_settle(Ok(())) {
            waiter.wake();
        }
    }
}

impl<
    'w,
    'r,
    's,
    'd: 'w,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Failed<'w, 'd, W, route::KeyTag<ID>, &'r Mailbox<'d, ID>>
    for Plan<I, EXPECTED, COUNT, &'r Endpoint<'s, 'd, ID>>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
{
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, route::KeyTag<ID>, &'r Mailbox<'d, ID>>,
        cause: ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        if let Ok(((), Some(waiter))) = key.try_settle(Err(cause)) {
            waiter.wake();
        }
    }
}
