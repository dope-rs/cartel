use crate::port::Instance;
use bindings::endpoint;
use cartel_core::frame::Sensitivity;
use dope::{
    core::{Errno, driver, driver::route::KeyTag, io::socket},
    manifold::{
        client::{
            app::{self, admit::Registered, connect::Full, failure::Observed, request},
            attempt, close, conn, open,
            session::{self, codec, policy, protocol, response, turns},
        },
        network::connection::egress,
        service::bindings,
    },
};
use driver::schedule::{self, app::Work, clock};
use o3::{
    base::{cell::region, time::Positive},
    buffer::{self, hold, resident},
};
use policy::admit;
use port::{CONNECTOR_CONNECTION_LIMIT, Port, requests};

use crate::{
    api::sql,
    port,
    port::Disposition,
    protocol::{Codec, encode},
};

mod drain;
mod failure;
mod payloads;
mod pending;
mod ready;
mod state;
mod turn;

pub use pending::Pending;
pub(super) use state::State;

#[doc(hidden)]
#[repr(transparent)]
pub struct Session(pub(crate) Codec);

pub(crate) type Owner<'life, 'd, I, const ID: u8> =
    endpoint::State<'life, 'd, Port<'d, I, ID>, Session, KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>;

type Context<'turn, 'd, I, const ID: u8> =
    turns::Context<'turn, 'd, State<I>, requests::Frame<'d>, KeyTag<ID>>;

impl<'life, 'd: 'life, I: Instance, const ID: u8>
    protocol::Spec<'life, 'd, Port<'d, I, ID>, KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT> for Session
{
    type Codec = crate::protocol::Codec;
    type Connect = Full;
    type ConnState = State<I>;
    type Failure = Observed;
    type Requests = request::Enabled;
    type Response = response::Resume<Pending<'d>, Pending<'d>>;
    type Receipt = ();
    type Send = requests::Frame<'d>;
    fn codec<'a>(owner: &'a Owner<'life, 'd, I, ID>) -> &'a crate::protocol::Codec {
        &owner.logic().0
    }
    fn decode<S>(
        owner: &mut Owner<'life, 'd, I, ID>,
        _: conn::Id<'d, KeyTag<ID>>,
        storage: &mut S,
        _: &mut (),
        budget: &resident::Budget<'d>,
        limit: codec::staging::Limit,
        ctx: &mut Context<'_, 'd, I, ID>,
    ) -> codec::Step<response::Delivery<Pending<'d>>>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        match owner
            .root()
            .receive(ctx, &owner.logic().0, storage, budget, limit)
        {
            Ok(step) => step,
            Err(error) => {
                codec::Step::rejected(owner.root().deliver(ctx, Err(crate::Error::Input(error))))
            }
        }
    }

    fn decode_eof<S>(
        owner: &mut Owner<'life, 'd, I, ID>,
        input: &mut (S, ()),
        _: &resident::Budget<'d>,
        _: codec::staging::Limit,
        ctx: &mut Context<'_, 'd, I, ID>,
    ) -> Result<codec::Finish<response::Delivery<Pending<'d>>>, response::Delivery<Pending<'d>>>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let bytes = input.0.as_ref();
        if bytes.is_empty() {
            return Ok(codec::Finish::Empty);
        }
        let error = match crate::protocol::Length::try_new(bytes.len()) {
            Err(error) => error,
            Ok(actual) => {
                let reason = match Codec::required(owner.logic().0.max_frame_bytes, bytes) {
                    Ok(required) => crate::protocol::Reason::FrameTruncated {
                        actual,
                        required: crate::protocol::Length::from_u32(required),
                    },
                    Err((reason, _)) => reason,
                };
                crate::Error::Protocol(reason)
            }
        };
        Ok(codec::Finish::Item(owner.root().deliver(ctx, Err(error))))
    }
}
impl<'life, 'd: 'life, I: Instance + 'life, const ID: u8>
    policy::Output<'life, 'd, Port<'d, I, ID>, KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT> for Session
{
    fn flush<'w, W: dope::manifold::network::wire::Spec + 'w>(
        owner: &mut Owner<'life, 'd, I, ID>,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, KeyTag<ID>>,
        input: dope::manifold::client::session::Input,
        _: &W::Connection<'w, KeyTag<ID>>,
    ) {
        if let Err(error) = owner.root().try_flush(ctx, input) {
            owner.root().fail(ctx, error);
        }
    }
}
impl<'life, 'd: 'life, I: Instance, const ID: u8>
    policy::Requests<'life, 'd, Port<'d, I, ID>, KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Session
{
    fn drain(
        owner: &Owner<'life, 'd, I, ID>,
        reqs: &mut request::Requests<'_, '_, 'd, Self::Send, KeyTag<ID>>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        owner.root().drain(reqs);
    }
}
impl<'life, 'd: 'life, I: Instance, const ID: u8>
    admit::Register<'life, 'd, Port<'d, I, ID>, KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Session
{
    fn register(
        owner: &Owner<'life, 'd, I, ID>,
        entry: &conn::Activation<'_, 'd, KeyTag<ID>>,
    ) -> app::Admission {
        owner.root().activate(entry)
    }
}

impl<'life, 'd: 'life, I: Instance, const ID: u8>
    policy::Connected<'life, 'd, Port<'d, I, ID>, KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Session
{
    type Activation = Registered;

    fn connect(
        owner: &mut Owner<'life, 'd, I, ID>,
        _: attempt::Completion<'_, 'd, KeyTag<ID>>,
        _: socket::Addr,
        ctx: turns::Startup<'_, 'd, Self::ConnState, Self::Send, KeyTag<ID>>,
    ) {
        let port = owner.root();
        let frame = (|| {
            let mut frame = port.control(Sensitivity::Plain)?;
            let mut out = encode::Writer(frame.spare());
            let result = out.startup(
                port.shared.database.user(),
                port.shared.database.database(),
                "cartel-pg",
                port.shared.database.schema(),
                sql::Timeout::DEFAULT.milliseconds(),
            );
            out.0.commit();
            result?;
            requests::Body::Owned(frame).try_complete()
        })();
        let conn = ctx.connection();
        let regions = ctx.driver.regions_mut();
        if let Err(error) =
            frame.and_then(|frame| requests::try_insert(&ctx.sink, &mut regions.0, frame))
        {
            ctx.state.fail(&port.shared, conn, &mut regions.0, error);
        }
    }
}
impl<'life, 'd: 'life, I: Instance, const ID: u8>
    policy::Failed<'life, 'd, Port<'d, I, ID>, KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT> for Session
{
    fn failed(
        owner: &mut Owner<'life, 'd, I, ID>,
        key: attempt::Completion<'_, 'd, KeyTag<ID>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        let shared = &owner.root().shared;
        shared.signals.failed(key.id(), cause);
        shared.wake_all();
    }
}
impl<'life, 'd: 'life, I: Instance, const ID: u8>
    policy::Exhausted<'life, 'd, Port<'d, I, ID>, KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Session
{
    fn exhaust(
        owner: &mut Owner<'life, 'd, I, ID>,
        key: attempt::Completion<'_, 'd, KeyTag<ID>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let shared = &owner.root().shared;
        shared.signals.exhaust(key.id(), cause);
        shared.wake_all();
    }
}
impl<'life, 'd: 'life, I: Instance + 'life, const ID: u8>
    policy::Lifecycle<'life, 'd, Port<'d, I, ID>, KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Session
{
    type Drain = session::app::drain::Ready;

    fn transmit_failed(
        owner: &Owner<'life, 'd, I, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        failure: conn::Transmit,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        let mode = Disposition::transmit(&failure);
        let mut cause = crate::Error::Transmit(failure);
        let shared = &owner.root().shared;
        if let Some(wake) = shared.try_close(conn, &mut cause, mode) {
            if matches!(mode, Disposition::Permanent) {
                shared.fail(cause);
            }
            wake.wake();
        }
        None
    }

    fn io_fail(
        owner: &mut Owner<'life, 'd, I, ID>,
        error: Errno,
        ctx: &mut Context<'_, 'd, I, ID>,
    ) {
        owner
            .root()
            .shared
            .reconnect(ctx.conn_id, crate::Error::Receive(error));
    }
    fn disconnect(
        owner: &mut Owner<'life, 'd, I, ID>,
        ctx: turns::Retired<'_, 'd, Self::ConnState, KeyTag<ID>, Owner<'life, 'd, I, ID>>,
    ) {
        let (link, state, region) = ctx.into_parts();
        if let Some(wake) = state.cancel(&owner.root().shared, region) {
            owner.root().shared.wake_connection(wake);
        }
        if state.entry().is_some() {
            state.phase = state::Phase::Failed;
        }
        owner.root().deactivate(link);
    }
    fn quarantine(
        owner: &Owner<'life, 'd, I, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        owner
            .root()
            .shared
            .reconnect(conn, crate::Error::Connection(reason));
    }
    fn clear_send<'turn>(
        owner: &Owner<'life, 'd, I, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        ctx: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        let (work, region) = ctx.parts();
        let port = owner.root();
        if port.shared.connection(conn).is_none() {
            return egress::Cleared::Done;
        }
        port.request_lane(conn)
            .clear(work, region, &port.shared.signals.egress)
    }
    fn clear_recv<'turn>(
        owner: &Owner<'life, 'd, I, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        _: close::Reason,
        ctx: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        let (work, region) = ctx.parts();
        owner.root().retire_replies(conn, work, region)
    }
    fn fence(
        owner: &Owner<'life, 'd, I, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        _: &State<I>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        if owner.root().is_idle::<false>(conn, region) {
            app::Fence::Ready
        } else {
            app::Fence::Pending
        }
    }
}
impl<'life, 'd: 'life, I: Instance, const ID: u8>
    policy::Scheduling<'life, 'd, Port<'d, I, ID>, KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Session
{
    fn park<'turn>(
        owner: &mut Owner<'life, 'd, I, ID>,
        work: Work<'turn, 'd>,
        region: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        owner.root().park(work, &mut region.0);
    }
    fn shutdown(owner: &mut Owner<'life, 'd, I, ID>) {
        owner.root().shared.wake_all();
    }
    fn progress(
        owner: &Owner<'life, 'd, I, ID>,
        _: &region::Token<region::Identity<'d>>,
        _clock: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> std::ops::ControlFlow<()> {
        owner.root().progress()
    }
    fn inbound(
        owner: &Owner<'life, 'd, I, ID>,
        conn: conn::Id<'d, KeyTag<ID>>,
        state: &State<I>,
        idle: Positive,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        match &state.phase {
            state::Phase::Startup
            | state::Phase::Sasl { .. }
            | state::Phase::AwaitingReady
            | state::Phase::Preparing { .. } => app::Inbound::Awaiting(idle),
            _ if owner.root().is_idle::<true>(conn, region) => app::Inbound::Quiescent,
            _ => app::Inbound::Awaiting(idle),
        }
    }
}
