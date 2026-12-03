use std::{cell, mem, pin};

use cartel_core::{
    deadline::{self, Elapsed, RequestPhase},
    frame::Buffer,
    queue,
    reply::{self, LaneIndex, order::Depth, usage::Counted},
};
use client::{ops::scripts::Invocation, plan::Error, settings};
use dope::core::executor::task::{context, wait};
use dope::{
    core::client::{Context, Provider, provider},
    core::driver::{self, route, schedule::app::Work},
    manifold::{
        app::{creation, env},
        client::{
            app::{Admission, Connected, Exhausted, failure},
            attempt, close,
            conn::{self, Activation, Id, engine::Machine},
            open::Exhaustion,
            session::ingress,
        },
        network::{
            client::topology::plan,
            conn::egress,
            wire::{self, Identity},
        },
        service::{self, bindings::failures::Root, discover, health, sync},
    },
    net,
    runtime::random,
};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    depot::{self, capacity::Physical, queue::indexed::shared},
};
use parser::{frame, storage};

use crate::{
    client,
    client::conn::Connection,
    protocol::{self, parser},
    value::Event,
};

pub(crate) mod app;
pub(crate) mod command;
mod failures;
mod requests;
pub(crate) mod routes;

use requests::Pools;
use routes::{Access, Acquire, Bind, Routes, slot};

pub(super) struct Activity<'d, const ID: u8> {
    pub(super) dispatch: wait::Notifier<'d>,
    leases: wait::Notifier<'d>,
    failures: region::Value<region::Identity<'d>, failures::Failures<'d, ID>>,
    terminal: cell::Cell<Option<Stop<'d, ID>>>,
}

#[derive(Clone, Copy)]
pub(super) enum Stop<'d, const ID: u8> {
    Closed(close::Reason),
    ParserWait(shared::Bounds),
    Exhausted {
        key: attempt::Id<'d, route::KeyTag<ID>>,
        cause: Exhaustion,
    },
}

const _: () = {
    assert!(mem::size_of::<Stop<'static, 17>>() <= mem::size_of::<client::Failure<'static>>());
    assert!(mem::size_of::<Option<Stop<'static, 17>>>() == mem::size_of::<Stop<'static, 17>>());
};

impl<'d, const ID: u8> Activity<'d, ID> {
    pub(super) fn try_dispatch<'target, 'poll>(
        &'target self,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: &context::Context<'poll, 'd>,
    ) -> Result<(), wait::Error<'d>> {
        self.dispatch.try_register(waiter, ctx)
    }

    pub(super) fn try_lease<'target, 'poll>(
        &'target self,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: &context::Context<'poll, 'd>,
    ) -> Result<(), wait::Error<'d>> {
        self.leases.try_register(waiter, ctx)
    }

    pub(super) fn fatal_cause(
        &self,
        region: &region::Token<region::Identity<'d>>,
    ) -> Option<crate::Error<'d, ID>> {
        if let Some(cause) = region.borrow(&self.failures).cause() {
            return Some(cause);
        }
        self.terminal.get().map(|cause| match cause {
            Stop::Closed(reason) => client::Failure::from_close(reason).into_error(),
            Stop::ParserWait(cause) => crate::Error::ParserWait(cause),
            Stop::Exhausted { key, cause } => crate::Error::ConnectionExhausted { key, cause },
        })
    }

    pub(super) fn record_stop(&self, err: Stop<'d, ID>) {
        if self.terminal.get().is_none() {
            self.terminal.set(Some(err));
        }
        self.wake_all();
    }

    pub(super) fn wake_send(&self) {
        self.dispatch.notify();
    }

    pub(super) fn wake_lease(&self) {
        self.leases.notify();
    }

    pub(super) fn wake_all(&self) {
        self.wake_send();
        self.wake_lease();
    }

    pub(super) fn flush(&self, work: Work<'_, 'd>) {
        self.dispatch.flush(work);
        self.leases.flush(work);
    }

    pub(super) fn is_pending(&self) -> bool {
        self.dispatch.is_pending() || self.leases.is_pending()
    }
}

pub struct Port<'s, 'd, const ID: u8 = 0> {
    pub(super) routes: Routes<'d, ID>,
    pub(super) queue: queue::Arena<'d, Buffer, ()>,
    pub(super) activity: Activity<'d, ID>,
    pub(super) deadline: deadline::Source<'d>,
    pub(super) codec: protocol::Codec<'s, 'd>,
    pub(super) requests: Pools,
    pub(super) responses: reply::Arena<
        'd,
        Event<Shared<resident::State<'d>>, frame::Array<'s, 'd>>,
        Counted,
        client::Failure<'d>,
        (),
        true,
        0,
    >,
}

impl<'s, 'd, const ID: u8> Port<'s, 'd, ID> {
    pub(super) fn is_active(&self) -> bool {
        self.routes.is_active()
    }

    pub fn try_new(
        config: &settings::Config,
        parser: &'s mut storage::Storage<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, Error> {
        *parser = storage::Storage::try_new(config.parser())?;
        let proof = driver.region_token().proof();
        let replies = reply::Storage::try_new(config.arena(), proof)?
            .try_arena::<client::Failure<'d>, ()>()?;
        let capacity = config.waiters();
        let send = wait::Notifier::new(driver.driver_ref(), capacity);
        let lease = wait::Notifier::new(driver.driver_ref(), capacity);
        let requests = Pools::try_new(config)?;
        let failures = failures::Failures::try_new(replies.capacity())?;
        let routes = Routes::try_new(config.connections())?;
        let queue = queue::Arena::try_new(config.queue(), driver.region_token())?
            .try_bind(replies.capacity())
            .map_err(Error::Queue)?;
        Ok(Self {
            routes,
            queue,
            activity: Activity {
                dispatch: send,
                leases: lease,
                failures: driver.region_token().bind(failures),
                terminal: cell::Cell::new(None),
            },
            deadline: deadline::Source::new(driver.driver_ref().timer(), config.window),
            codec: protocol::Codec::new(config.max_frame(), config.frame_values(), parser),
            requests,
            responses: replies,
        })
    }

    pub(super) fn fail(
        &self,
        token: conn::Id<'d, route::KeyTag<ID>>,
        err: client::Failure<'d>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        if let Some(conn) = self.withdraw(token, client::Failure::from(&err), region) {
            let owner = region.borrow_mut(&self.activity.failures);
            // SAFETY: this Port's routes returned the admitted id before this projection.
            let physical = unsafe {
                depot::raw::Proof::<_, Physical>::new((owner, LaneIndex::from_conn(conn.lane())))
            };
            drop(failures::Failures::record(physical, err));
            self.activity.wake_all();
        }
    }

    pub(super) fn discard<T>(&self, value: T) {
        drop(value);
        self.activity.wake_send();
    }

    pub fn try_bind<
        'port,
        E,
        I: Invocation + Unpin + 'port,
        const EXPECTED: i64,
        const COUNT: usize,
    >(
        &'port self,
        config: &settings::Config,
        init: frame::Plan<I, EXPECTED, COUNT>,
        plan: plan::Plan<route::KeyTag<ID>, { client::CONNECTOR_CONNECTION_LIMIT }>,
        set: service::Snapshot<
            service::Endpoint<
                <E::Transport as net::Transport>::Addr,
                <E::Transport as net::Transport>::Addr,
            >,
        >,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Machine<
            'port,
            'd,
            route::KeyTag<ID>,
            frame::Plan<I, EXPECTED, COUNT, &'port Self>,
            service::Pool<
                'd,
                route::KeyTag<ID>,
                E::Transport,
                sync::Replace,
                <E::Transport as net::Transport>::Addr,
                16,
                discover::Silent<{ client::CONNECTOR_CONNECTION_LIMIT }>,
            >,
            E,
        >,
        creation::Error,
    >
    where
        E: env::Spec<Wire = Identity> + 'd,
        <E::Transport as net::Transport>::Addr: Eq,
    {
        let memory = config.memory_bound().ingress;
        let ingress =
            ingress::Plan::local(ingress::Bytes::from_limit(memory.retained), memory.owners);
        let app = init.bind(self);
        let hash = random::HashState::new(driver, health::Domain::for_id(ID));
        let pool = plan
            .bind(Identity, hash)
            .prepare::<_, _, _, sync::Replace, _, E, 16>(ingress, Root, app, set, driver)?;
        Ok(pool)
    }

    pub(crate) fn activate<R>(
        &self,
        act: &Activation<'_, 'd, route::KeyTag<ID>, R>,
    ) -> Result<(), close::Directive> {
        let token = act.connection();
        let ready = act.ready();
        let lane = act.lane();
        let Some(conn) = self.routes.get(lane.slot().index().into_usize()) else {
            return Err(activation_rejected());
        };
        let index = LaneIndex::from_conn(lane);
        let response = self
            .responses
            .try_lane(index)
            .map_err(|_| activation_rejected())?;
        if matches!(conn.bind(token, ready), Bind::Occupied) {
            return Err(activation_rejected());
        }
        response.bind_retire(ready);
        Ok(())
    }

    pub(crate) fn mark_ready(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Ready {
        let Some(conn) = self.routes.mark_ready(token) else {
            return Ready::Rejected;
        };
        let id = conn.connection();
        let reps = self.lane(id);
        let lane = self.request_lane(conn.connection());
        publish(&conn, reps.depth(region), lane, region);
        let owner = region.borrow_mut(&self.activity.failures);
        // SAFETY: this Port admitted the id against responses; failures has that same extent.
        let physical = unsafe {
            depot::raw::Proof::<_, Physical>::new((owner, LaneIndex::from_conn(id.lane())))
        };
        drop(failures::Failures::clear(physical));
        self.activity.wake_all();
        Ready::Committed
    }

    pub(crate) fn responses(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<
        reply::Lane<
            '_,
            'd,
            Event<Shared<resident::State<'d>>, frame::Array<'s, 'd>>,
            Counted,
            client::Failure<'d>,
            (),
            true,
            0,
        >,
    > {
        let conn = self.routes.bound(token)?.0;
        Some(self.lane(conn.connection()))
    }

    pub(crate) fn withdraw(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        err: client::Failure<'d>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Id<'d, route::KeyTag<ID>>> {
        let conn = self.routes.fail(token, err)?;
        let id = conn.connection();
        withdraw(&conn, self.lane(id), region);
        Some(id)
    }

    pub(crate) fn reconnect(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        let Some(conn) = self.routes.reconnect(token) else {
            return;
        };
        withdraw(&conn, self.lane(conn.connection()), region);
        self.activity.wake_all();
    }

    pub(crate) fn try_lease<'app, B: ?Sized>(
        &'app self,
        redis: client::Redis<'app, 's, 'd, B, ID>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Connection<'app, 's, 'd, B, ID>> {
        refresh(self, region);
        for _ in 0..self.routes.len() {
            let conn = self.routes.pop::<0>()?;
            let token = conn.connection();
            match conn.acquire(token) {
                Acquire::Acquired => {}
                Acquire::Stale => continue,
            }
            self.lane(conn.connection()).deactivate(region);
            return Some(Connection::new(redis, conn));
        }
        None
    }

    pub(super) fn release(&self, conn: &slot::Bound<'_, 'd, ID>) {
        if let Release::Shared = conn.release(conn.connection()) {
            conn.schedule::<1>(conn.connection());
            self.activity.wake_all();
        }
    }

    pub(crate) fn lane(
        &self,
        id: Id<'d, route::KeyTag<ID>>,
    ) -> reply::Lane<
        '_,
        'd,
        Event<Shared<resident::State<'d>>, frame::Array<'s, 'd>>,
        Counted,
        client::Failure<'d>,
        (),
        true,
        0,
    > {
        // SAFETY: this Port's routes yield only IDs admitted by activate into these responses.
        let physical = unsafe {
            depot::raw::Proof::<_, Physical>::new((
                &self.responses,
                LaneIndex::from_conn(id.lane()),
            ))
        };
        reply::Arena::lane(physical)
    }

    pub(crate) fn request_lane(
        &self,
        id: Id<'d, route::KeyTag<ID>>,
    ) -> queue::Lane<'_, 'd, Buffer, ()> {
        // SAFETY: this same Port binds this queue extent once; the ID came from its admitted routes.
        let physical = unsafe {
            depot::raw::Proof::<_, Physical>::new((&self.queue, LaneIndex::from_conn(id.lane())))
        };
        queue::Arena::from_source(physical)
    }

    pub(crate) fn fail_reply(
        &self,
        cause: client::Failure<'d>,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &protocol::ConnState,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        let policy = match state.phase() {
            protocol::Phase::Init(_)
            | protocol::Phase::Advance(_)
            | protocol::Phase::Unsolicited => cause.start_policy(),
            protocol::Phase::Offline | protocol::Phase::Ready => close::Policy::Reconnect,
        };
        close.request(close::Directive::with_policy(cause.close_reason(), policy));
        self.fail(id, cause, driver.region_token());
    }
}

impl<'storage, 'd: 'storage, const ID: u8, E, I, const EXPECTED: i64, const COUNT: usize>
    provider::Bind<'d, client::Node<ID, E, frame::Plan<I, EXPECTED, COUNT>>>
    for Port<'storage, 'd, ID>
where
    E: env::Spec<Wire = Identity> + 'd,
    <E::Transport as net::Transport>::Addr: Eq,
    I: Invocation + Unpin + 'd,
{
    type Error = creation::Error;
    type Root<'port>
        = Machine<
        'port,
        'd,
        route::KeyTag<ID>,
        frame::Plan<I, EXPECTED, COUNT, &'port Self>,
        service::Pool<
            'd,
            route::KeyTag<ID>,
            E::Transport,
            sync::Replace,
            <E::Transport as net::Transport>::Addr,
            16,
            discover::Silent<{ client::CONNECTOR_CONNECTION_LIMIT }>,
        >,
        E,
    >
    where
        Self: 'port,
        'd: 'port;

    fn bind<'port>(
        &'port self,
        client::Node {
            config,
            set,
            plan,
            init,
        }: client::Node<ID, E, frame::Plan<I, EXPECTED, COUNT>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self::Root<'port>, Self::Error>
    where
        'd: 'port,
    {
        self.try_bind(&config, init, plan, set, driver)
    }
}

impl<'life, 's, 'd: 'life, I: Unpin, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    Provider<'d> for frame::Plan<I, EXPECTED, COUNT, &'life Port<'s, 'd, ID>>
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

impl<'s, 'd, const ID: u8> app::Root<'d, ID> for Port<'s, 'd, ID> {
    type Port = Self;
    type Failure = failure::Controlled;

    fn port(&self) -> &Self {
        self
    }

    fn retired(&self, _: close::Reason) {
        self.activity.wake_all();
    }
}

pub(crate) const RESPONSE_TIMEOUT: Elapsed = Elapsed::new(RequestPhase::Response);

#[derive(Clone, Copy)]
pub(crate) enum Ready {
    Committed,
    Rejected,
}

enum Release {
    Shared,
    Retired,
}

pub(crate) enum Link {
    Unchanged,
    Added,
}

fn activation_rejected() -> close::Directive {
    close::Directive::cut_final(close::Reason::Local(close::LocalOrigin::ResourceFailure))
}

fn withdraw<'s, 'd, const ID: u8>(
    conn: &slot::Bound<'_, 'd, ID>,
    reps: reply::Lane<
        '_,
        'd,
        Event<Shared<resident::State<'d>>, frame::Array<'s, 'd>>,
        Counted,
        client::Failure<'d>,
        (),
        true,
        0,
    >,
    region: &mut region::Token<region::Identity<'d>>,
) {
    let token = conn.connection();
    conn.unlink::<0>(token);
    conn.unlink::<1>(token);
    reps.deactivate(region);
}

pub(crate) fn publish<'d, const ID: u8>(
    conn: &slot::Bound<'_, 'd, ID>,
    depth: Depth,
    reqs: queue::Lane<'_, 'd, Buffer, ()>,
    region: &mut region::Token<region::Identity<'d>>,
) -> Link {
    if depth != Depth::ZERO || !reqs.is_empty(region) {
        return Link::Unchanged;
    }
    conn.schedule::<0>(conn.connection());
    Link::Added
}

fn refresh<'s, 'd, const ID: u8>(
    state: &Port<'s, 'd, ID>,
    region: &mut region::Token<region::Identity<'d>>,
) {
    let mut deferred = None;
    while state.routes.front::<1>() != deferred {
        let Some(conn) = state.routes.pop::<1>() else {
            return;
        };
        let token = conn.connection();
        if !matches!(conn.access(), Some((id, Access::Shared)) if id == token) {
            continue;
        }
        let reps = state.lane(conn.connection());
        let reqs = state.request_lane(conn.connection());
        match publish(&conn, reps.depth(region), reqs, region) {
            Link::Unchanged => {
                deferred.get_or_insert(token);
                conn.schedule::<1>(conn.connection());
            }
            Link::Added => {}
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
> Connected<'w, 'd, W, route::KeyTag<ID>> for frame::Plan<I, EXPECTED, COUNT, &'r Port<'s, 'd, ID>>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
{
    fn register(&self, entry: &conn::Activation<'_, 'd, route::KeyTag<ID>>) -> Admission {
        let port = self.root;
        match port.activate(entry) {
            Ok(()) => Admission::Attached,
            Err(reason) => {
                port.activity.record_stop(Stop::Closed(reason.reason()));
                Admission::Rejected(reason)
            }
        }
    }

    fn connect(
        &mut self,
        entry: conn::Activation<'_, 'd, route::KeyTag<ID>>,
        state: &mut Self::ConnState,
        close: &conn::Closing,
        queue: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, _) = entry.into_parts();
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
> Exhausted<'w, 'd, W, route::KeyTag<ID>> for frame::Plan<I, EXPECTED, COUNT, &'r Port<'s, 'd, ID>>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, route::KeyTag<ID>>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let port = self.root;
        port.activity.record_stop(Stop::Exhausted {
            key: key.id(),
            cause,
        });
    }
}
