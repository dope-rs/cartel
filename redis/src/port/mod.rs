use dope::manifold::network::conn::egress::metadata::Queue;
use std::{cell, mem};

use cartel_core::{
    deadline::{self, Elapsed, RequestPhase},
    frame::Buffer,
    queue,
    reply::{self, order::Depth, usage::Counted},
};
use client::{ops::scripts::Invocation, plan::Error, settings};
use dope::core::{client::provider, executor::task::wait};
use dope::{
    core::driver::{self, route},
    manifold::{
        app::{Maintain, Park, creation, env},
        client::{
            app::{Admission, Connected, Exhausted},
            attempt, close,
            conn::{self, Activation, Id, engine::Machine, open::Exhaustion},
            session::ingress,
        },
        network::{
            client::topology::plan,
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
    depot::queue::indexed::shared,
};
use parser::{frame, storage};

use crate::{
    client,
    protocol::{self, parser},
};

mod activity;
pub(crate) mod app;
pub(crate) mod command;
mod requests;
pub(crate) mod routes;
mod sealed;
pub(crate) mod submit;

pub(crate) use activity::Activity;
use requests::Pools;
use routes::{Bind, Closing, Routes, slot};
use sealed::failures::Failures;

type Pool<'port, 'd, const ID: u8, App, E> = Machine<
    'port,
    'd,
    route::KeyTag<ID>,
    App,
    service::Pool<
        'd,
        route::KeyTag<ID>,
        <E as env::Spec>::Transport,
        sync::Replace,
        <<E as env::Spec>::Transport as net::Transport>::Addr,
        16,
        discover::Silent<{ client::CONNECTOR_CONNECTION_LIMIT }>,
    >,
    E,
>;
type Stored<'s, 'd> = crate::value::Event<Shared<resident::State<'d>>, frame::Array<'s, 'd>>;
type Replies<'s, 'd> = reply::raw::Arena<'d, Stored<'s, 'd>, Counted, client::Failure, (), true, 0>;
type Admitted<'app, 's, 'd, const N: usize = 0> = reply::raw::Receiver<&'app Replies<'s, 'd>, N>;
type Lane<'a, 's, 'd> =
    reply::raw::Lane<'a, 'd, Stored<'s, 'd>, Counted, client::Failure, (), true, 0>;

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
    assert!(mem::size_of::<Stop<'static, 17>>() <= mem::size_of::<client::Failure>());
    assert!(mem::size_of::<Option<Stop<'static, 17>>>() == mem::size_of::<Stop<'static, 17>>());
};

pub struct Port<'s, 'd, const ID: u8 = 0> {
    pub(super) routes: Routes<'d, ID>,
    pub(super) queue: queue::Arena<'d, Buffer, ()>,
    pub(super) activity: Activity<'d, ID>,
    pub(super) deadline: deadline::Source<'d>,
    pub(super) codec: protocol::Codec<'s, 'd>,
    pub(super) requests: Pools,
    pub(super) responses: Replies<'s, 'd>,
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
        let replies = reply::raw::Storage::try_new(config.arena(), proof)?
            .try_arena::<client::Failure, ()>()?;
        let capacity = config.waiters();
        let send = wait::Notifier::new(driver.driver_ref(), capacity);
        let lease = wait::Notifier::new(driver.driver_ref(), capacity);
        let requests = Pools::try_new(config)?;
        let failures = Failures::try_new(replies.capacity())?;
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
        err: impl Into<client::Recorded<'d>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        let err = err.into();
        if let Some(lane) = self.withdraw(token, Closing::Failure(&err), region) {
            region.borrow_mut(&self.activity.failures).record(lane, err);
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
        set: crate::Endpoints<<E::Transport as net::Transport>::Addr>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Pool<'port, 'd, ID, frame::Plan<I, EXPECTED, COUNT, &'port Self>, E>, creation::Error>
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

    pub(crate) fn activate<R>(&self, act: &Activation<'_, 'd, route::KeyTag<ID>, R>) -> Admission {
        let token = act.connection();
        let ready = act.ready();
        let index = reply::raw::LaneIndex::from_conn(act.lane());
        if let Some(conn) = self.routes.get(index.get())
            && let Ok(response) = self.responses.try_lane(index)
            && matches!(conn.bind(token, ready), Bind::Bound)
        {
            response.bind_retire(ready);
            Admission::Attached
        } else {
            let reason = close::Reason::Local(close::LocalOrigin::ResourceFailure);
            self.activity.record_stop(Stop::Closed(reason));
            Admission::Rejected(close::Directive::cut_final(reason))
        }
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
        let lane = sealed::requests(self, reps.index());
        publish(&conn, reps.depth(region), lane, region);
        region.borrow_mut(&self.activity.failures).clear(reps);
        self.activity.wake_all();
        Ready::Committed
    }

    pub(crate) fn responses(&self, token: Id<'d, route::KeyTag<ID>>) -> Option<Lane<'_, 's, 'd>> {
        let conn = self.routes.bound(token)?.0;
        Some(self.lane(conn.connection()))
    }

    pub(crate) fn withdraw(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        cause: Closing<&client::Recorded<'d>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Lane<'_, 's, 'd>> {
        let conn = self.routes.close(token, cause)?;
        let lane = self.lane(conn.connection());
        conn.withdraw(lane, region);
        Some(lane)
    }

    pub(crate) fn reconnect(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        if self.withdraw(token, Closing::Timeout, region).is_some() {
            self.activity.wake_all();
        }
    }

    pub(crate) fn try_lease(
        &self,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Option<slot::Bound<'_, 'd, ID>> {
        slot::refresh(self, region);
        for _ in 0..self.routes.len() {
            let conn = self.routes.pop::<0>()?;
            let Some(id) = conn.acquire() else {
                continue;
            };
            self.lane(id).deactivate(region);
            return Some(conn);
        }
        None
    }

    pub(super) fn cancel(&self, id: Id<'d, route::KeyTag<ID>>) {
        if self.routes.close(id, Closing::Cancel).is_some() {
            self.activity.wake_all();
        }
    }

    pub(crate) fn lane(&self, id: Id<'d, route::KeyTag<ID>>) -> Lane<'_, 's, 'd> {
        sealed::responses(self, reply::raw::LaneIndex::from_conn(id.lane()))
    }

    pub(crate) fn request_lane(
        &self,
        id: Id<'d, route::KeyTag<ID>>,
    ) -> queue::raw::Lane<'_, 'd, Buffer, ()> {
        sealed::requests(self, reply::raw::LaneIndex::from_conn(id.lane()))
    }

    pub(crate) fn fail_reply(
        &self,
        cause: client::Failure,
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
        = Pool<'port, 'd, ID, frame::Plan<I, EXPECTED, COUNT, &'port Self>, E>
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

impl<'d, const ID: u8> Maintain<'d> for &Port<'_, 'd, ID> {
    fn park(self, Park { work, regions }: Park<'_, '_, 'd>) {
        if let Some(_freed) = self.responses.maintain(work, &mut regions.0) {
            self.activity.wake_all();
        }
        self.activity.flush(work);
    }
}

pub(crate) const RESPONSE_TIMEOUT: Elapsed = Elapsed::new(RequestPhase::Response);

#[derive(Clone, Copy)]
pub(crate) enum Ready {
    Committed,
    Rejected,
}

pub(crate) enum Link {
    Unchanged,
    Added,
}

pub(crate) fn publish<'d, const ID: u8>(
    conn: &slot::Bound<'_, 'd, ID>,
    depth: Depth,
    reqs: queue::raw::Lane<'_, 'd, Buffer, ()>,
    region: &mut region::Token<region::Identity<'d>>,
) -> Link {
    if depth != Depth::ZERO || !reqs.is_empty(region) {
        return Link::Unchanged;
    }
    conn.schedule::<0>();
    Link::Added
}

impl<
    'w,
    'r: 'w,
    's: 'r,
    'd: 's,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> Connected<'w, 'd, W, route::KeyTag<ID>> for frame::Plan<I, EXPECTED, COUNT, &'r Port<'s, 'd, ID>>
where
    W: wire::Spec + 'd,
{
    fn register(&self, entry: &conn::Activation<'_, 'd, route::KeyTag<ID>>) -> Admission {
        self.root.activate(entry)
    }

    fn connect(
        &mut self,
        entry: conn::Activation<'_, 'd, route::KeyTag<ID>>,
        state: &mut Self::ConnState,
        close: &conn::Closing,
        queue: Queue<'_, 'd, Self::Send>,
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
    'r: 'w,
    's: 'r,
    'd: 's,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> Exhausted<'w, 'd, W, route::KeyTag<ID>> for frame::Plan<I, EXPECTED, COUNT, &'r Port<'s, 'd, ID>>
where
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
