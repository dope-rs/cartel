use dope::manifold::network::conn::egress::metadata::Queue;
use std::{cell, mem};

use cartel_core::{
    deadline::{self, Elapsed, RequestPhase},
    frame::Buffer,
    queue,
    reply::{self, order::Depth, usage::Counted},
};
use client::{ops::scripts::Invocation, plan::Error, settings};
use dope::core::executor::task::wait;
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
    depot::{self, capacity::Physical, queue::indexed::shared},
};
use parser::{frame, storage};

use crate::{
    client,
    client::conn::Connection,
    protocol::{self, parser},
    value::Event,
};

mod activity;
pub(crate) mod app;
pub(crate) mod command;
mod failures;
mod requests;
pub(crate) mod routes;

pub(crate) use activity::Activity;
use requests::Pools;
use routes::{Acquire, Bind, Routes, slot};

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

pub struct Port<'s, 'd, const ID: u8 = 0> {
    pub(super) routes: Routes<'d, ID>,
    pub(super) queue: queue::Arena<'d, Buffer, ()>,
    pub(super) activity: Activity<'d, ID>,
    pub(super) deadline: deadline::Source<'d>,
    pub(super) codec: protocol::Codec<'s, 'd>,
    pub(super) requests: Pools,
    pub(super) responses: reply::raw::Arena<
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
        let replies = reply::raw::Storage::try_new(config.arena(), proof)?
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
                depot::raw::Proof::<_, Physical>::new((
                    owner,
                    reply::raw::LaneIndex::from_conn(conn.lane()),
                ))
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
        let index = reply::raw::LaneIndex::from_conn(lane);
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
            depot::raw::Proof::<_, Physical>::new((
                owner,
                reply::raw::LaneIndex::from_conn(id.lane()),
            ))
        };
        drop(failures::Failures::clear(physical));
        self.activity.wake_all();
        Ready::Committed
    }

    pub(crate) fn responses(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<
        reply::raw::Lane<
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
        conn.withdraw(self.lane(id), region);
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
        conn.withdraw(self.lane(conn.connection()), region);
        self.activity.wake_all();
    }

    pub(crate) fn try_lease<'app, B: ?Sized>(
        &'app self,
        redis: client::Redis<'app, 's, 'd, B, ID>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Connection<'app, 's, 'd, B, ID>> {
        slot::refresh(self, region);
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
    ) -> reply::raw::Lane<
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
                reply::raw::LaneIndex::from_conn(id.lane()),
            ))
        };
        reply::raw::Arena::lane(physical)
    }

    pub(crate) fn request_lane(
        &self,
        id: Id<'d, route::KeyTag<ID>>,
    ) -> queue::Lane<'_, 'd, Buffer, ()> {
        // SAFETY: this same Port binds this queue extent once; the ID came from its admitted routes.
        let physical = unsafe {
            depot::raw::Proof::<_, Physical>::new((
                &self.queue,
                reply::raw::LaneIndex::from_conn(id.lane()),
            ))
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

impl<
    'w,
    'r: 'w,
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
