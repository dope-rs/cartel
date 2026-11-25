use cartel_core::{frame::Buffer, reply::order::Cutoff};
use codec::mode;
use codec::staging::Limit;
use dope::{
    core::{Errno, driver, driver::route, io::socket},
    manifold::{
        client::{
            app::{self, admit::Registered, connect::Full, failure, request},
            attempt::{self, ConnectFault},
            close, conn, open as opening,
            session::{self, codec, policy, protocol, response, turns},
        },
        network::{connection::egress, wire},
    },
};
use driver::schedule::{self, app::Work, clock};
use o3::{
    base::{cell::region, time::Positive},
    buffer::{self, hold, resident},
};
use policy::admit;

use crate::{
    Owner, Port,
    client::{
        self, CONNECTOR_CONNECTION_LIMIT,
        ops::scripts::Invocation,
        settings::init::{Plan, Step},
    },
    port,
    protocol::Phase,
};
mod pending;
pub(crate) use pending::Pending;
pub(in crate::client) mod init;
pub(in crate::client) mod reply;

pub trait Root<'d, const ID: u8> {
    type Port;
    type Failure: failure::Mode;

    fn port(&self) -> &Self::Port;

    fn complete(
        &self,
        _: &attempt::Completion<'_, 'd, route::KeyTag<ID>>,
        _: Result<(), ConnectFault>,
    ) {
    }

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
    'r,
    's,
    'd: 'r,
    P,
    I: Unpin,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> protocol::Spec<'r, 'd, P, route::KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Plan<I, EXPECTED, COUNT>
where
    's: 'r,
    'd: 's,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    type Codec = crate::protocol::Codec<'s, 'd>;
    type Connect = Full;
    type ConnState = crate::protocol::ConnState;
    type Failure = P::Failure;
    type Mode = mode::Stored;
    type Requests = request::Enabled;
    type Response = response::Resume<Pending<'s, 'd>, Pending<'s, 'd>>;
    type Receipt = (Option<Step>, Cutoff);
    type Send = Buffer;
    fn codec<'a>(owner: &'a Owner<'r, 'd, P, Self, ID>) -> &'a Self::Codec {
        &owner.root().port().codec
    }

    fn receipt(
        owner: &Owner<'r, 'd, P, Self, ID>,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        state: &Self::ConnState,
        region: &region::Token<region::Identity<'d>>,
    ) -> Self::Receipt {
        let step = match state.phase() {
            Phase::Init(step) => Some(step),
            _ => None,
        };
        let cutoff = owner
            .root()
            .port()
            .responses(conn)
            .map_or(Cutoff::EMPTY, |lane| lane.cutoff(region));
        (step, cutoff)
    }

    fn received(
        owner: &mut Owner<'r, 'd, P, Self, ID>,
        (step, cutoff): Self::Receipt,
        has_prefix: bool,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, route::KeyTag<ID>>,
    ) {
        ctx.state.received(step, has_prefix);
        owner
            .root()
            .port()
            .received(ctx.conn_id, cutoff, has_prefix, ctx.region());
    }
}
impl<
    'r,
    's,
    'd: 'r,
    P: 'r,
    I: Invocation + Unpin + 'r,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> policy::Output<'r, 'd, P, route::KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Plan<I, EXPECTED, COUNT>
where
    's: 'r,
    'd: 's,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    fn sent(
        owner: &mut Owner<'r, 'd, P, Self, ID>,
        _: conn::Id<'d, route::KeyTag<ID>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        owner.root().port().activity.wake_send();
    }

    fn flush<'w, W: wire::Spec + 'w>(
        owner: &mut Owner<'r, 'd, P, Self, ID>,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, route::KeyTag<ID>>,
        input: dope::manifold::client::session::Input,
        _: &W::Connection<'w, route::KeyTag<ID>>,
    ) {
        let port = owner.root().port();
        if let Phase::Advance(step) = ctx.state.phase() {
            owner.logic().advance(port, step, input, ctx);
            return;
        }
        if matches!(ctx.state.phase(), Phase::Unsolicited) {
            if matches!(input, session::Input::Partial)
                && matches!(ctx.close_status(), conn::CloseStatus::Open)
            {
                port.fail_reply(client::Failure::UnexpectedResponse, ctx);
            }
            return;
        }
        match port.try_input(ctx.conn_id, input) {
            Ok(()) => port.activity.wake_send(),
            Err(cause) => port.fail_reply(cause, ctx),
        }
    }

    fn cancel(
        owner: &Owner<'r, 'd, P, Self, ID>,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        owner.root().port().activity.wake_send();
    }
}

impl<
    'r,
    's,
    'd: 'r,
    P,
    I: Unpin,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> policy::Requests<'r, 'd, P, route::KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Plan<I, EXPECTED, COUNT>
where
    's: 'r,
    'd: 's,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    fn drain(
        owner: &Owner<'r, 'd, P, Self, ID>,
        reqs: &mut request::Requests<'_, '_, 'd, Self::Send, route::KeyTag<ID>>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let port = owner.root().port();
        let token = reqs.connection();
        let Err(cause) = port.drain(reqs) else {
            return;
        };
        reqs.close(close::Directive::cut_retry(cause.close_reason()));
        port.fail(token, cause, reqs.region());
    }
}
impl<
    'r,
    's,
    'd: 'r,
    P,
    I: Unpin,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> admit::Register<'r, 'd, P, route::KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Plan<I, EXPECTED, COUNT>
where
    's: 'r,
    'd: 's,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    fn register(
        owner: &Owner<'r, 'd, P, Self, ID>,
        entry: &conn::Activation<'_, 'd, route::KeyTag<ID>>,
    ) -> app::Admission {
        let port = owner.root().port();
        match port.activate(entry) {
            Ok(()) => app::Admission::Attached,
            Err(reason) => {
                port.activity
                    .record_stop(port::Stop::Closed(reason.reason()));
                owner.root().complete(entry.completion(), Ok(()));
                app::Admission::Rejected(reason)
            }
        }
    }
}
impl<
    'r,
    's,
    'd: 'r,
    P,
    I: Invocation + Unpin,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> policy::Connected<'r, 'd, P, route::KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Plan<I, EXPECTED, COUNT>
where
    's: 'r,
    'd: 's,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    type Activation = Registered;

    fn connect(
        owner: &mut Owner<'r, 'd, P, Self, ID>,
        key: attempt::Completion<'_, 'd, route::KeyTag<ID>>,
        _: socket::Addr,
        ctx: turns::Startup<'_, 'd, Self::ConnState, Self::Send, route::KeyTag<ID>>,
    ) {
        owner.logic().start(owner.root().port(), ctx);
        owner.root().complete(&key, Ok(()));
    }
}
impl<
    'r,
    's,
    'd: 'r,
    P,
    I: Unpin,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> policy::Exhausted<'r, 'd, P, route::KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Plan<I, EXPECTED, COUNT>
where
    's: 'r,
    'd: 's,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    fn exhaust(
        owner: &mut Owner<'r, 'd, P, Self, ID>,
        key: attempt::Completion<'_, 'd, route::KeyTag<ID>>,
        cause: opening::Exhaustion,
        _: &mut driver::Context<'_, 'd>,
    ) {
        owner
            .root()
            .port()
            .activity
            .record_stop(port::Stop::Exhausted {
                key: key.id(),
                cause,
            });
        owner.root().complete(&key, Ok(()));
    }
}
impl<
    'r,
    's,
    'd: 'r,
    P,
    I: Unpin,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> policy::Failed<'r, 'd, P, route::KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Plan<I, EXPECTED, COUNT>
where
    's: 'r,
    'd: 's,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>, Failure = failure::Observed>,
{
    fn failed(
        owner: &mut Owner<'r, 'd, P, Self, ID>,
        key: attempt::Completion<'_, 'd, route::KeyTag<ID>>,
        cause: ConnectFault,
        _: &mut driver::Context<'_, 'd>,
    ) {
        owner.root().complete(&key, Err(cause));
    }
}
impl<
    'r,
    's,
    'd: 'r,
    P: 'r,
    I: Unpin,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> policy::Lifecycle<'r, 'd, P, route::KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Plan<I, EXPECTED, COUNT>
where
    's: 'r,
    'd: 's,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    type Drain = session::app::drain::Ready;

    fn transmit_failed(
        owner: &Owner<'r, 'd, P, Self, ID>,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        failure: conn::Transmit,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        owner
            .root()
            .port()
            .fail(conn, client::Failure::Transmit(failure), &mut regions.0);
        None
    }

    fn io_fail(
        owner: &mut Owner<'r, 'd, P, Self, ID>,
        error: Errno,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, route::KeyTag<ID>>,
    ) {
        owner
            .root()
            .port()
            .fail(ctx.conn_id, client::Failure::Receive(error), ctx.region());
    }

    fn disconnect(
        owner: &mut Owner<'r, 'd, P, Self, ID>,
        ctx: turns::Retired<'_, 'd, Self::ConnState, route::KeyTag<ID>, Owner<'r, 'd, P, Self, ID>>,
    ) {
        let reason = ctx.reason();
        owner
            .root()
            .port()
            .routes
            .retire(ctx.into_drained());
        owner.root().retired(reason);
    }
    fn quarantine(
        owner: &Owner<'r, 'd, P, Self, ID>,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        owner
            .root()
            .port()
            .quarantine(conn, reason, &mut regions.0);
    }
    fn clear_send<'turn>(
        owner: &Owner<'r, 'd, P, Self, ID>,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        ctx: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        let port = owner.root().port();
        port.clear_send(conn, ctx)
    }
    fn clear_recv<'turn>(
        owner: &Owner<'r, 'd, P, Self, ID>,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        _: close::Reason,
        ctx: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        owner.root().port().clear_recv(conn, ctx)
    }
    fn fence(
        owner: &Owner<'r, 'd, P, Self, ID>,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        _: &Self::ConnState,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        use cartel_core::reply::order::Depth;

        match owner.root().port().responses(conn) {
            Some(reps) if reps.depth(region) != Depth::ZERO => app::Fence::Pending,
            Some(_) | None => app::Fence::Ready,
        }
    }
}
impl<
    'r,
    's,
    'd: 'r,
    P,
    I: Unpin,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> policy::Scheduling<'r, 'd, P, route::KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Plan<I, EXPECTED, COUNT>
where
    's: 'r,
    'd: 's,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    fn park<'turn>(
        owner: &mut Owner<'r, 'd, P, Self, ID>,
        work: Work<'turn, 'd>,
        region: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let port = owner.root().port();
        if let Some(_released) = port.maintain(work, &mut region.0) {
            port.activity.wake_all();
        }
        port.activity.flush(work);
    }
    fn shutdown(owner: &mut Owner<'r, 'd, P, Self, ID>) {
        owner.root().port().activity.wake_all();
    }
    fn progress(
        owner: &Owner<'r, 'd, P, Self, ID>,
        _: &region::Token<region::Identity<'d>>,
        _clock: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> std::ops::ControlFlow<()> {
        use cartel_core::reply::Work;

        let port = owner.root().port();
        match port.work() {
            Work::Pending => std::ops::ControlFlow::Break(()),
            Work::Idle if port.activity.is_pending() => std::ops::ControlFlow::Break(()),
            Work::Idle => std::ops::ControlFlow::Continue(()),
        }
    }
    fn inbound(
        owner: &Owner<'r, 'd, P, Self, ID>,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        state: &Self::ConnState,
        base: Positive,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        use cartel_core::reply::order::Depth;

        match state.phase() {
            Phase::Init(_) | Phase::Advance(_) | Phase::Unsolicited => app::Inbound::Awaiting(base),
            Phase::Offline | Phase::Ready => match owner.root().port().responses(conn) {
                Some(reps) if reps.depth(region) != Depth::ZERO => app::Inbound::Awaiting(base),
                Some(_) | None => app::Inbound::Quiescent,
            },
        }
    }
}

impl<
    'r,
    's,
    'd: 'r,
    P,
    I: Unpin,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> protocol::Stored<'r, 'd, P, route::KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Plan<I, EXPECTED, COUNT>
where
    's: 'r,
    'd: 's,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    fn blocked(
        owner: &Owner<'r, 'd, P, Self, ID>,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        state: &mut <Self::Codec as codec::Stateful>::State<'d>,
    ) -> session::Blocking {
        let port = owner.root().port();
        if let Some(target) = port.routes.target(conn) {
            match state.builder.wait(conn, target) {
                Ok(()) => session::Blocking::Registered,
                Err(cause) => {
                    port.activity.record_stop(port::Stop::ParserWait(cause));
                    session::Blocking::Unsupported
                }
            }
        } else {
            session::Blocking::Unsupported
        }
    }

    fn decode<S>(
        owner: &mut Owner<'r, 'd, P, Self, ID>,
        _: conn::Id<'d, route::KeyTag<ID>>,
        storage: &mut <Self::Codec as codec::Stateful>::Storage<S>,
        state: &mut <Self::Codec as codec::Stateful>::State<'d>,
        budget: &resident::Budget<'d>,
        limit: Limit,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, route::KeyTag<ID>>,
    ) -> codec::Step<<Self::Response as response::Plan>::Delivery>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let port = owner.root().port();
        port.codec.receive(
            storage,
            state,
            budget,
            limit,
            (port, ctx),
            reply::frame::<ID, EXPECTED, COUNT>,
            reply::refuse::<ID>,
        )
    }

    fn finish<S>(
        owner: &mut Owner<'r, 'd, P, Self, ID>,
        input: &mut (
            <Self::Codec as codec::Stateful>::Storage<S>,
            <Self::Codec as codec::Stateful>::State<'d>,
        ),
        _: &resident::Budget<'d>,
        _: Limit,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, route::KeyTag<ID>>,
    ) -> Result<
        codec::Finish<<Self::Response as response::Plan>::Delivery>,
        <Self::Response as response::Plan>::Delivery,
    >
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let (storage, state) = input;
        let port = owner.root().port();
        let finish = match port.codec.eof(storage.as_ref().len(), state) {
            Some(failure) => {
                reply::reject(port, failure, ctx);
                codec::Finish::Item(response::Outcome::committed())
            }
            None => codec::Finish::Empty,
        };
        Ok(finish)
    }
}
