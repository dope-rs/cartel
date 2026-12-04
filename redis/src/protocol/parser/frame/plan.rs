use crate::{
    Port,
    client::{self, ops::scripts::Invocation},
    port::app::Root,
    protocol::{
        self, Phase,
        parser::frame::{
            Error, Step,
            start::{Auth, Command, begin, fail, ready, try_secret},
        },
    },
};
use cartel_core::{
    frame::Buffer,
    reply::{Progress, order::Cutoff},
};
use dope::manifold::app::Maintain;
use dope::{
    core::{
        Errno,
        client::{Context, Provider},
        driver::{
            self, route,
            schedule::{self, app::Work, clock, ready},
        },
    },
    manifold::{
        client::{
            app::{self, SendEvents, connect::Full, request, resume::Retained},
            close::{self, Request as _},
            conn, session,
        },
        network::{
            conn::egress::{self, metadata::Queue},
            wire,
        },
    },
};
use o3::{
    alloc,
    base::{cell::region, time::Positive},
    buffer::storage::{AllocError, Shared},
    mem::slot,
};
use std::convert::Infallible;
use std::ops::ControlFlow;

/// State replayed on every physical Redis connection before pool admission.
pub struct Plan<I: Unpin = Infallible, const EXPECTED: i64 = 0, const COUNT: usize = 0, P = ()> {
    pub(crate) root: P,
    auth: Option<Auth>,
    database: Option<u32>,
    client_name: Option<Shared>,
    eval: [I; COUNT],
}

impl Default for Plan {
    fn default() -> Self {
        Self::new()
    }
}

impl Plan {
    pub const fn new() -> Self {
        Self {
            root: (),
            auth: None,
            database: None,
            client_name: None,
            eval: [],
        }
    }

    /// Requires this EVAL integer reply before each physical connection is admitted.
    pub fn eval<const EXPECTED: i64, I: Invocation + Unpin>(self, call: I) -> Plan<I, EXPECTED, 1> {
        Plan {
            root: self.root,
            auth: self.auth,
            database: self.database,
            client_name: self.client_name,
            eval: [call],
        }
    }
}

impl<I: Unpin, const EXPECTED: i64, const COUNT: usize> Plan<I, EXPECTED, COUNT> {
    pub fn password(mut self, password: impl AsRef<[u8]>) -> Result<Self, alloc::Error> {
        self.auth = Some(Auth::Password(try_secret(password.as_ref())?));
        Ok(self)
    }

    pub fn user(
        mut self,
        username: impl AsRef<[u8]>,
        password: impl AsRef<[u8]>,
    ) -> Result<Self, Error> {
        self.auth = Some(Auth::User {
            username: Shared::try_copy(username.as_ref()).map_err(Error::Username)?,
            password: try_secret(password.as_ref()).map_err(Error::Password)?,
        });
        Ok(self)
    }

    pub const fn select(mut self, database: u32) -> Self {
        self.database = Some(database);
        self
    }

    pub fn name(mut self, name: impl AsRef<[u8]>) -> Result<Self, AllocError> {
        self.client_name = Some(Shared::try_copy(name.as_ref())?);
        Ok(self)
    }

    pub fn bind<P>(self, root: P) -> Plan<I, EXPECTED, COUNT, P> {
        Plan {
            root,
            auth: self.auth,
            database: self.database,
            client_name: self.client_name,
            eval: self.eval,
        }
    }
}

impl<I: Unpin, const EXPECTED: i64, const COUNT: usize, P> Plan<I, EXPECTED, COUNT, P> {
    pub const fn database(&self) -> Option<u32> {
        self.database
    }

    pub fn client_name(&self) -> Option<&[u8]> {
        self.client_name.as_ref().map(AsRef::as_ref)
    }

    fn first(&self) -> Option<Command<'_>> {
        self.auth
            .as_ref()
            .map(Command::Authenticate)
            .or_else(|| self.next(Step::Authenticate))
    }

    fn next(&self, step: Step) -> Option<Command<'_>> {
        match step {
            Step::Authenticate => match self.database {
                Some(database) => Some(Command::Select(database)),
                None => self.client_name().map(Command::Name),
            },
            Step::Select => self.client_name().map(Command::Name),
            Step::SetClientName | Step::Eval => None,
        }
    }
}

impl<I: Invocation + Unpin, const EXPECTED: i64, const COUNT: usize, P>
    Plan<I, EXPECTED, COUNT, P>
{
    pub(crate) fn start<'s, 'd, const ID: u8>(
        &self,
        port: &crate::Port<'s, 'd, ID>,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &mut protocol::ConnState,
        close: &conn::Closing,
        queue: Queue<'_, 'd, Buffer>,
        driver: &mut driver::Local<'d>,
    ) {
        state.reset();
        begin(
            port,
            self.first(),
            self.eval.first(),
            id,
            state,
            close,
            queue,
            driver,
        );
    }
}

impl<'r, 's: 'r, 'd: 's, P, I, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    session::Observation<'d, Self, protocol::ConnState, route::KeyTag<ID>>
    for Plan<I, EXPECTED, COUNT, &'r P>
where
    I: Invocation + Unpin + 'r,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>> + 'r,
{
    type Receipt = (Option<Step>, Cutoff);

    fn receipt(
        app: &Self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &protocol::ConnState,
        region: &region::Token<region::Identity<'d>>,
    ) -> Self::Receipt {
        let step = match state.phase() {
            Phase::Init(step) => Some(step),
            _ => None,
        };
        let cutoff = app
            .root
            .port()
            .responses(id)
            .map_or(Cutoff::EMPTY, |lane| lane.cutoff(region));
        (step, cutoff)
    }

    fn inbound(
        app: &Self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &protocol::ConnState,
        base: Positive,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        use cartel_core::reply::order::Depth;

        match state.phase() {
            Phase::Init(_) | Phase::Advance(_) | Phase::Unsolicited => app::Inbound::Awaiting(base),
            Phase::Offline | Phase::Ready => match app.root.port().responses(id) {
                Some(reps) if reps.depth(region) != Depth::ZERO => app::Inbound::Awaiting(base),
                Some(_) | None => app::Inbound::Quiescent,
            },
        }
    }
}

impl<
    'r,
    's: 'r,
    'd: 's,
    P: 'r,
    I: Invocation + Unpin + 'r,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> SendEvents<'d, Buffer, route::KeyTag<ID>> for &mut Plan<I, EXPECTED, COUNT, &'r P>
where
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    fn sent(
        self,
        _: conn::Id<'d, route::KeyTag<ID>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.root.port().activity.wake_send();
    }

    fn cancel(
        self,
        payload: slot::Occupied<'_, Buffer>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.root.port().activity.wake_send();
    }
}

impl<
    'r,
    's: 'r,
    'd: 's,
    P,
    I: Invocation + Unpin + 'r,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Prepare<'d, protocol::ConnState, Buffer, route::KeyTag<ID>>
    for &Plan<I, EXPECTED, COUNT, &'r P>
where
    P: Root<'d, ID, Port = Port<'s, 'd, ID>> + 'r,
{
    fn prepare(self, out: app::Output<'_, 'd, protocol::ConnState, Buffer, route::KeyTag<ID>>) {
        let app::Output {
            id,
            state,
            close,
            queue,
            driver,
            input,
        } = out;
        let port = self.root.port();
        match state.phase() {
            Phase::Advance(step) => {
                if !matches!(close.status(), conn::CloseStatus::Open) {
                    return;
                }
                match input {
                    session::Input::Empty if COUNT != 0 && step == Step::Eval => {
                        ready(port, id, state, close, driver)
                    }
                    session::Input::Empty => begin(
                        port,
                        self.next(step),
                        self.eval.first(),
                        id,
                        state,
                        close,
                        queue,
                        driver,
                    ),
                    session::Input::Partial => {
                        fail(port, client::Failure::UnexpectedResponse, id, close, driver);
                    }
                    session::Input::Yield | session::Input::Blocked => {}
                }
                return;
            }
            Phase::Unsolicited => {
                if input != session::Input::Partial
                    || !matches!(close.status(), conn::CloseStatus::Open)
                {
                    return;
                }
            }
            Phase::Offline | Phase::Init(_) | Phase::Ready => {
                if input != session::Input::Partial
                    || !port.routes.bound(id).is_some_and(|(_, frontier)| {
                        frontier.is_some_and(|[first, _]| first.is_empty())
                    })
                {
                    port.activity.wake_send();
                    return;
                }
            }
        }
        port.fail_reply(
            client::Failure::UnexpectedResponse,
            id,
            state,
            close,
            driver,
        );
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
> app::Application<'w, 'd, W, route::KeyTag<ID>> for Plan<I, EXPECTED, COUNT, &'r P>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    type ConnState = protocol::ConnState;
    type Continuation = Retained;
    type Connect = Full;
    type Failure = P::Failure;
    type Send = Buffer;
    type Requests = request::Enabled;

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send, route::KeyTag<ID>>> {
        Some(self)
    }

    fn output(
        &mut self,
    ) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send, route::KeyTag<ID>>> {
        Some(&*self)
    }

    fn send_failed(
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
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        self.root
            .port()
            .fail(id, client::Failure::Receive(error), driver.region_token());
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, route::KeyTag<ID>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        reason: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.root.port().routes.retire(proof);
        self.root.retired(*reason);
    }

    fn clear_recv(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        let port = self.root.port();
        let Some((conn, cause)) = port.routes.failure(id) else {
            return egress::Cleared::Done;
        };
        match port
            .lane(conn.connection())
            .fail(work, driver.region_token(), &cause)
        {
            Progress::Pending(_) => egress::Cleared::Retry,
            Progress::Complete(_) => egress::Cleared::Done,
        }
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

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        Some(self.root.port())
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        Some(&self.root.port().activity)
    }

    fn progress(
        &self,
        _: &region::Token<region::Identity<'d>>,
        _clock: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        use cartel_core::reply::Work;

        let port = self.root.port();
        match port.responses.work() {
            Work::Pending => ControlFlow::Break(()),
            Work::Idle if port.activity.is_pending() => ControlFlow::Break(()),
            Work::Idle => ControlFlow::Continue(()),
        }
    }
}

impl<'life, 's, 'd: 'life, I: Unpin, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    Provider<'d> for Plan<I, EXPECTED, COUNT, &'life Port<'s, 'd, ID>>
{
    type Client<'app>
        = client::Redis<'app, 's, 'd, Self, ID>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (source, bound) = context.into_parts();
        client::Redis {
            port: bound.bind(source.get_ref().root),
        }
    }
}
