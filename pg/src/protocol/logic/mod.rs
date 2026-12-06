use crate::{
    api::sql,
    port::{Disposition, Instance, Port, requests},
    protocol::{Codec, encode},
};
use cartel_core::frame::Sensitivity;
use dope::manifold::app::Maintain;
use dope::manifold::network::conn::egress::metadata::Queue;
use dope::{
    core::{
        Errno,
        driver::{
            self,
            route::KeyTag,
            schedule::{self, app::Work, clock},
        },
        topology::lending,
    },
    manifold::{
        client::{
            app::{self, connect::Full, failure::Observed, request, resume},
            attempt, close,
            conn::{self, open},
            session,
        },
        network::{conn::egress, wire},
    },
};
use o3::{
    base::{cell::region, time::Positive},
    buffer::write::Commit,
    mem::slot,
};
use std::{ops::ControlFlow, pin::Pin};

mod drain;
mod payloads;
mod pending;
mod state;

pub use pending::Pending;
pub(super) use state::State;

#[doc(hidden)]
pub struct Session<'port, 'd: 'port, I: Instance, const ID: u8> {
    pub(crate) port: &'port Port<'d, I, ID>,
    pub(crate) codec: Codec,
}

impl<'port, 'd: 'port, I: Instance, const ID: u8>
    session::Observation<'d, Self, State<'port, 'd, I, ID>, KeyTag<ID>>
    for Session<'port, 'd, I, ID>
{
    type Receipt = ();

    fn inbound(
        app: &Self,
        id: conn::Id<'d, KeyTag<ID>>,
        state: &State<'port, 'd, I, ID>,
        idle: Positive,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        match &state.phase {
            state::Phase::Startup
            | state::Phase::Sasl { .. }
            | state::Phase::AwaitingReady
            | state::Phase::Preparing { .. } => app::Inbound::Awaiting(idle),
            _ if app.port.is_idle::<true>(id, token) => app::Inbound::Quiescent,
            _ => app::Inbound::Awaiting(idle),
        }
    }
}

impl<'port, 'd: 'port, I: Instance + 'port, const ID: u8> lending::Root<'d>
    for Session<'port, 'd, I, ID>
{
    type Provider = &'port Port<'d, I, ID>;

    fn provider(self: Pin<&Self>) -> Pin<&Self::Provider> {
        Pin::new(&self.get_ref().port)
    }
}

impl<'port, 'd, I: Instance, const ID: u8>
    app::Prepare<'d, State<'port, 'd, I, ID>, requests::Frame<'d>, KeyTag<ID>>
    for &Session<'port, 'd, I, ID>
{
    fn prepare(
        self,
        out: app::Output<'_, 'd, State<'port, 'd, I, ID>, requests::Frame<'d>, KeyTag<ID>>,
    ) {
        if let Err(error) = out
            .state
            .try_flush(self.port, out.id, out.queue, out.driver, out.input)
        {
            out.state
                .fail(&self.port.shared, out.id, out.driver.region_token(), error);
        }
    }
}

impl<'port, 'w, 'd: 'port + 'w, I: Instance, W, const ID: u8>
    app::Application<'w, 'd, W, KeyTag<ID>> for Session<'port, 'd, I, ID>
where
    W: wire::Spec + 'd,
{
    type ConnState = State<'port, 'd, I, ID>;
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Send = requests::Frame<'d>;
    type Requests = request::Enabled;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send, KeyTag<ID>>> {
        Some(&*self)
    }

    fn send_failed(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        failure: conn::Transmit,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        let mut cause = crate::Error::Transmit(failure);
        let mode = cause.startup();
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
        _: &mut State<'port, 'd, I, ID>,
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        self.port.shared.reconnect(id, crate::Error::Receive(error));
    }

    fn clear_recv(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.port.retire(id, work, driver.region_token())
    }

    fn fence(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
        _: &State<'port, 'd, I, ID>,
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
        mut state: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        driver: &mut driver::Local<'d>,
    ) {
        let state = state.get_mut().as_mut();
        if let Some(wake) = state.cancel(&self.port.shared, driver.region_token()) {
            self.port.shared.wake(wake);
        }
        if state.entry().is_some() {
            state.phase = state::Phase::Failed;
        }
        self.port.deactivate(proof);
    }

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        Some(self.port)
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        Some(self.port)
    }

    fn progress(
        &self,
        _: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        self.port.progress()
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
        self.port.requests.drain(&self.port.shared, reqs);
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
        entry: conn::Activation<'_, 'd, KeyTag<ID>>,
        state: &mut State<'port, 'd, I, ID>,
        _: &conn::Closing,
        sink: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, _) = entry.into_parts();
        let port = self.port;
        let frame = (|| {
            let mut frame = port.requests.control(Sensitivity::Plain)?;
            let mut out = encode::Writer(frame.spare());
            let result = out.startup(
                port.shared.database.user(),
                port.shared.database.database(),
                "cartel-pg",
                port.shared.database.schema(),
                sql::Timeout::DEFAULT.milliseconds(),
            );
            Commit::commit(out.0);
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

mod parser;

mod startup;
