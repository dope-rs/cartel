use crate::{
    Buffer, Port,
    client::{self, ops::scripts::Initial},
    port::{Stop, app::Root, routes},
    protocol::{
        self, Phase,
        parser::frame::{Error, Step},
    },
};
use cartel_core::reply::order::Depth;
use dope::manifold::app::Maintain;
use dope::{
    core::{
        Errno,
        driver::{
            self, route,
            schedule::{self, app::Work, clock},
        },
    },
    manifold::{
        client::{
            app::{
                self, Admission, Connected, Exhausted, SendEvents, connect::Full, request,
                resume::Retained,
            },
            attempt, close,
            conn::{self, open::Exhaustion},
            session,
        },
        network::{
            conn::egress::{self, metadata::Queue},
            wire,
        },
    },
};
use o3::{
    alloc,
    base::{Either, cell::region, time::Positive},
    buffer::storage::{AllocError, Shared},
    mem::slot,
};
use std::convert::Infallible;
use std::ops::ControlFlow;

mod prepare;
mod start;
use start::{Auth, Command, begin, try_secret};

/// State replayed on every physical Redis connection before pool admission.
pub struct Plan<I: Unpin = Infallible, const EXPECTED: i64 = 0, const COUNT: usize = 0, P = ()> {
    pub(crate) root: P,
    auth: Option<Auth>,
    resp3: bool,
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
            resp3: false,
            database: None,
            client_name: None,
            eval: [],
        }
    }

    /// Requires this EVAL integer reply before each physical connection is admitted.
    pub fn eval<const EXPECTED: i64, I: Initial + Unpin>(self, call: I) -> Plan<I, EXPECTED, 1> {
        Plan {
            root: self.root,
            auth: self.auth,
            resp3: self.resp3,
            database: self.database,
            client_name: self.client_name,
            eval: [call],
        }
    }
}

impl<I: Unpin, const EXPECTED: i64, const COUNT: usize> Plan<I, EXPECTED, COUNT> {
    pub const fn resp3(mut self) -> Self {
        self.resp3 = true;
        self
    }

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
            resp3: self.resp3,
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

    fn next(&self, step: Step) -> Option<Either<Command<'_>, &I>> {
        let command = match step {
            Step::Authenticate | Step::Hello => self
                .database
                .map(Command::Select)
                .or_else(|| self.client_name().map(Command::Name)),
            Step::Select => self.client_name().map(Command::Name),
            Step::SetClientName => None,
            Step::Eval => return None,
        };
        command
            .map(Either::Left)
            .or_else(|| self.eval.first().map(Either::Right))
    }
}

impl<
    'w,
    'r: 'w,
    's: 'r,
    'd: 's,
    I: Initial + Unpin + 'r,
    P: 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> Connected<'w, 'd, W, route::KeyTag<ID>, P::Receipt<'r>> for Plan<I, EXPECTED, COUNT, &'r P>
where
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
    W: wire::Spec + 'd,
{
    fn register(
        &self,
        entry: &conn::Activation<'_, 'd, route::KeyTag<ID>, P::Receipt<'r>>,
    ) -> Admission {
        let status = self.root.port().activate(entry);
        if let Admission::Rejected(_) = status {
            self.root.settle(entry.completion(), Ok(()));
        }
        status
    }

    fn connect(
        &mut self,
        entry: conn::Activation<'_, 'd, route::KeyTag<ID>, P::Receipt<'r>>,
        state: &mut Self::ConnState,
        close: &conn::Closing,
        queue: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let first = if self.resp3 {
            Some(Either::Left(Command::Hello(self.auth.as_ref())))
        } else {
            self.auth
                .as_ref()
                .map(|auth| Either::Left(Command::Authenticate(auth)))
                .or_else(|| self.next(Step::Authenticate))
        };
        begin(
            self.root.port(),
            first,
            entry.connection(),
            state,
            close,
            queue,
            driver,
        );
        self.root.settle(entry.completion(), Ok(()));
    }
}

impl<
    'w,
    'r: 'w,
    's: 'r,
    'd: 's,
    I: Initial + Unpin + 'r,
    P: 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> Exhausted<'w, 'd, W, route::KeyTag<ID>, P::Receipt<'r>> for Plan<I, EXPECTED, COUNT, &'r P>
where
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, route::KeyTag<ID>, P::Receipt<'r>>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.root.port().activity.record_stop(Stop::Exhausted {
            key: key.id(),
            cause,
        });
        self.root.settle(&key, Ok(()));
    }
}

impl<'r, 's: 'r, 'd: 's, P, I, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    session::Observation<'d, Self, protocol::ConnState<'r, 's, 'd, ID>, route::KeyTag<ID>>
    for Plan<I, EXPECTED, COUNT, &'r P>
where
    I: Initial + Unpin + 'r,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>> + 'r,
{
    type Receipt = (Option<Step>, protocol::Cutoff<'d, ID>);

    fn receipt(
        _: &Self,
        _: conn::Id<'d, route::KeyTag<ID>>,
        state: &protocol::ConnState<'r, 's, 'd, ID>,
        region: &region::Token<region::Identity<'d>>,
    ) -> Self::Receipt {
        match state.phase() {
            Phase::Init(step) => (Some(step), protocol::Cutoff::<ID>::EMPTY),
            Phase::Ready(lane) => (None, lane.cutoff(region)),
            _ => (None, protocol::Cutoff::<ID>::EMPTY),
        }
    }

    fn inbound(
        _: &Self,
        _: conn::Id<'d, route::KeyTag<ID>>,
        state: &protocol::ConnState<'r, 's, 'd, ID>,
        base: Positive,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        use cartel_core::reply::order::Depth;
        if state.sideband == protocol::Sideband::Reply
            && match state.phase() {
                Phase::Offline => true,
                Phase::Ready(lane) => lane.depth(region) == Depth::ZERO,
                _ => false,
            }
        {
            app::Inbound::Quiescent
        } else {
            app::Inbound::Awaiting(base)
        }
    }
}

impl<
    'r,
    's: 'r,
    'd: 's,
    P: 'r,
    I: Initial + Unpin + 'r,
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
    'w,
    'r: 'w,
    's: 'r,
    'd: 's,
    P: 'r,
    I: Initial + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Application<'w, 'd, W, route::KeyTag<ID>> for Plan<I, EXPECTED, COUNT, &'r P>
where
    W: wire::Spec + 'd,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    type ConnState = protocol::ConnState<'r, 's, 'd, ID>;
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
        reason: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        routes::clear(self.root.port(), id, reason, work, driver.region_token())
    }

    fn fence(
        &self,
        _: conn::Id<'d, route::KeyTag<ID>>,
        state: &Self::ConnState,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        if matches!(state.phase(), Phase::Ready(lane) if lane.depth(region) != Depth::ZERO) {
            app::Fence::Pending
        } else {
            app::Fence::Ready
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
