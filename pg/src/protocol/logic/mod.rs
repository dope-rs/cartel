use crate::port::Instance;
use cartel_core::frame::Sensitivity;
use dope::{
    core::{Errno, driver, driver::route::KeyTag, topology::lending},
    manifold::{
        client::{
            app::{self, connect::Full, failure::Observed, request},
            attempt, close, conn, open, session,
        },
        network::{connection::egress, wire},
    },
};
use driver::schedule::{self, app::Work, clock};
use o3::base::{cell::region, time::Positive};
use port::{Port, requests};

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
pub struct Session<'port, 'd: 'port, I: Instance, const ID: u8> {
    pub(crate) port: &'port Port<'d, I, ID>,
    pub(crate) codec: Codec,
}

impl<'port, 'd: 'port, I: Instance + 'port, const ID: u8> lending::Root<'d>
    for Session<'port, 'd, I, ID>
{
    type Provider = &'port Port<'d, I, ID>;

    fn provider(self: std::pin::Pin<&Self>) -> std::pin::Pin<&Self::Provider> {
        std::pin::Pin::new(&self.get_ref().port)
    }
}

impl<'port, 'w, 'd: 'port + 'w, I: Instance, W, const ID: u8>
    app::Application<'w, 'd, W, KeyTag<ID>> for Session<'port, 'd, I, ID>
where
    W: wire::Spec + 'd,
{
    type ConnState = State<I>;
    type Continuation = app::resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = requests::Frame<'d>;
    type Requests = request::Enabled;

    fn flush(
        &mut self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &mut State<I>,
        _: &conn::Closing,
        _: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
        input: session::Input,
        _: &W::Connection<'w, KeyTag<ID>>,
    ) {
        if let Err(error) = self.port.try_flush(id, state, sink, driver, input) {
            state.fail(&self.port.shared, id, driver.region_token(), error);
        }
    }

    fn transmit_failed(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        failure: conn::Transmit,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        let mode = Disposition::transmit(&failure);
        let mut cause = crate::Error::Transmit(failure);
        let shared = &self.port.shared;
        if let Some(wake) = shared.try_close(id, &mut cause, mode) {
            if matches!(mode, Disposition::Permanent) {
                shared.fail(cause);
            }
            wake.wake();
        }
        None
    }

    fn io_fail(
        &mut self,
        error: Errno,
        id: conn::Id<'d, KeyTag<ID>>,
        _: &mut State<I>,
        _: &impl close::Request,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.port.shared.reconnect(id, crate::Error::Receive(error));
    }

    fn quarantine(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        _: &mut State<I>,
        reason: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.port
            .shared
            .reconnect(id, crate::Error::Connection(reason));
    }

    fn clear_send(
        &mut self,
        id: conn::Id<'d, KeyTag<ID>>,
        _: &State<I>,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        if self.port.shared.connection(id).is_none() {
            return egress::Cleared::Done;
        }
        self.port.request_lane(id).clear(
            work,
            driver.region_token(),
            &self.port.shared.signals.egress,
        )
    }

    fn clear_recv(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.port.retire_replies(id, work, driver.region_token())
    }

    fn fence(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        _: &State<I>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        if self.port.is_idle::<false>(id, token) {
            app::Fence::Ready
        } else {
            app::Fence::Pending
        }
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, KeyTag<ID>, Self>,
        state: &mut State<I>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        driver: &mut driver::Local<'d>,
    ) {
        if let Some(wake) = state.cancel(&self.port.shared, driver.region_token()) {
            self.port.shared.wake_connection(wake);
        }
        if state.entry().is_some() {
            state.phase = state::Phase::Failed;
        }
        self.port.deactivate(proof);
    }

    fn park(
        &mut self,
        work: Work<'_, 'd>,
        region: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.port.park(work, &mut region.0);
    }

    fn shutdown(&mut self) {
        self.port.shared.wake_all();
    }

    fn progress(
        &self,
        _: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> std::ops::ControlFlow<()> {
        self.port.progress()
    }

    fn inbound(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &State<I>,
        idle: Positive,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        match &state.phase {
            state::Phase::Startup
            | state::Phase::Sasl { .. }
            | state::Phase::AwaitingReady
            | state::Phase::Preparing { .. } => app::Inbound::Awaiting(idle),
            _ if self.port.is_idle::<true>(id, token) => app::Inbound::Quiescent,
            _ => app::Inbound::Awaiting(idle),
        }
    }
}

impl<'port, 'w, 'd: 'port + 'w, I: Instance, W, const ID: u8> app::Requests<'w, 'd, W, KeyTag<ID>>
    for Session<'port, 'd, I, ID>
where
    W: wire::Spec + 'd,
{
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, KeyTag<ID>, Self, W>,
        reqs: &mut request::Requests<'_, '_, 'd, Self::Send, KeyTag<ID>>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.port.drain(reqs);
    }
}

impl<'port, 'w, 'd: 'port + 'w, I: Instance, W, const ID: u8> app::Connected<'w, 'd, W, KeyTag<ID>>
    for Session<'port, 'd, I, ID>
where
    W: wire::Spec + 'd,
{
    fn register(&self, entry: &conn::Activation<'_, 'd, KeyTag<ID>>) -> app::Admission {
        self.port.activate(entry)
    }

    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, KeyTag<ID>>,
        state: &mut State<I>,
        _: &conn::Closing,
        sink: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, _) = activation.into_parts();
        let port = self.port;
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
            o3::buffer::write::Commit::commit(out.0);
            result?;
            requests::Body::Owned(frame).try_complete()
        })();
        let id = lifetime.connection();
        let region = driver.region_token();
        if let Err(error) = frame.and_then(|frame| requests::try_insert(&sink, region, frame)) {
            state.fail(&port.shared, id, region, error);
        }
    }
}

impl<'port, 'w, 'd: 'port + 'w, I: Instance, W, const ID: u8> app::Failed<'w, 'd, W, KeyTag<ID>>
    for Session<'port, 'd, I, ID>
where
    W: wire::Spec + 'd,
{
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, KeyTag<ID>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        let shared = &self.port.shared;
        shared.signals.failed(key.id(), cause);
        shared.wake_all();
    }
}

impl<'port, 'w, 'd: 'port + 'w, I: Instance, W, const ID: u8> app::Exhausted<'w, 'd, W, KeyTag<ID>>
    for Session<'port, 'd, I, ID>
where
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, KeyTag<ID>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let shared = &self.port.shared;
        shared.signals.exhaust(key.id(), cause);
        shared.wake_all();
    }
}
