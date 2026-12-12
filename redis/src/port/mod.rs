use std::{cell, time};

use cartel_core::{
    deadline::{self, Elapsed, RequestPhase},
    frame::Buffer,
    queue,
    reply::{self, order::Depth, usage::Counted},
};
use client::{ops::scripts::Initial, plan::Error, settings};
use dope::core::{
    client::{Context, Provider, provider},
    executor::task::wait,
};
use dope::{
    core::driver::{
        self, route,
        schedule::{clock::timer, ready},
        settings::Resource,
    },
    manifold::{
        app::{Maintain, Park, creation, env},
        client::{
            app::Admission,
            attempt, close,
            conn::{self, Activation, Id, engine::Machine, open::Exhaustion},
        },
        network::{
            client::topology::plan,
            conn::{egress, identity::Bind},
            wire::Identity,
        },
        service::{self, bindings::failures::Root, discover, health, sync},
    },
    net,
    runtime::random,
};
use o3::{
    base::cell::region,
    depot::queue::indexed::{self, fifo::store},
    mem,
};
use parser::{frame, storage};

use crate::{
    Lane, Stored, client,
    protocol::{self, parser},
};

mod activity;
mod listen;
pub(crate) use listen::Listen;
pub(crate) mod app;
pub(crate) mod command;
mod requests;
pub(crate) mod routes;
mod sealed;
pub(crate) mod submit;

pub(crate) use activity::Activity;
pub(crate) use requests::Pools;
use routes::{Closing, Routes, State, slot::Slot};
use sealed::failures::Failures;
use submit::Queued;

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
type Pending<'d> = (egress::NonEmpty<Buffer>, timer::Alarm<'d>);
type Store<'d, const ID: u8> = store::Store<(), routes::Conn<'d, ID>, 1, ()>;
type Entry<'a, 'd, const ID: u8> = store::Entry<'a, (), routes::Conn<'d, ID>, 1, ()>;
type Input<'i, 'd> = mem::raw::Occupied<'i, Pending<'d>>;
type Replies<'s, 'd> =
    reply::raw::Arena<'d, Stored<'s, 'd>, Counted, client::Failure, Option<Queued>, true, 0>;
type Admitted<'app, 's, 'd, const N: usize = 0> = reply::raw::Receiver<&'app Replies<'s, 'd>, N>;

#[derive(Clone, Copy)]
pub(super) enum Stop<'d, const ID: u8> {
    Closed(close::Reason),
    ParserWait(indexed::Bounds),
    Exhausted {
        key: attempt::Id<'d, route::KeyTag<ID>>,
        cause: Exhaustion,
    },
}

const _: () = {
    assert!(size_of::<Stop<'static, 17>>() <= size_of::<client::Failure>());
    assert!(size_of::<Option<Stop<'static, 17>>>() == size_of::<Stop<'static, 17>>());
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
    fn retire(
        &self,
        reply: Admitted<'_, 's, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        if reply.retire_in(region).is_some() {
            self.activity.wake_all();
        }
    }

    pub fn plan(
        config: &settings::Config,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<plan::Plan<route::KeyTag<ID>, { client::CONNECTOR_CONNECTION_LIMIT }>, Error> {
        plan::Plan::new(
            config.connections(),
            plan::Spec::new(base, max)
                .map_err(Error::Retry)?
                .with_egress(config.memory_bound().egress),
        )
        .map_err(Error::Connector)
    }

    pub fn try_new(
        config: &settings::Config,
        parser: &'s mut storage::Storage<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, Error> {
        *parser = storage::Storage::try_new(config.parser())?;
        let proof = driver.region_token().proof();
        let replies = reply::raw::Storage::try_new(config.arena(), proof)?
            .try_arena::<client::Failure, Option<Queued>>()?;
        let capacity = config.waiters();
        let send = wait::Notifier::new(driver.driver_ref(), capacity);
        let lease = wait::Notifier::new(driver.driver_ref(), capacity);
        let requests = Pools::try_new(config)?;
        let failures = Failures::try_new(replies.capacity())?;
        let routes = Routes::try_new(&replies)?;
        let queue = queue::Arena::try_new(config.queue(), driver.region_token())?;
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

    pub fn try_bind<'port, E, I: Initial + Unpin + 'port, const EXPECTED: i64, const COUNT: usize>(
        &'port self,
        config: &settings::Config,
        init: frame::Plan<I, EXPECTED, COUNT>,
        plan: plan::Plan<route::KeyTag<ID>, { client::CONNECTOR_CONNECTION_LIMIT }>,
        set: crate::Endpoints<<E::Transport as net::Transport>::Addr>,
        driver: &mut driver::Local<'d>,
        (seed, domains): (
            region::Seed<'d, <route::KeyTag<ID> as route::Identity>::Path>,
            &'d mut <client::Node<ID, E> as Resource>::Domains,
        ),
    ) -> Result<Pool<'port, 'd, ID, frame::Plan<I, EXPECTED, COUNT, &'port Self>, E>, creation::Error>
    where
        E: env::Spec<Wire = Identity> + 'd,
        <E::Transport as net::Transport>::Addr: Eq,
    {
        let ingress = config.memory_bound().ingress.plan();
        let app = init.bind(self);
        let hash = random::HashState::new(driver, health::Domain::for_id(ID));
        let (origin, leaf) = seed.split();
        plan.bind(Identity, hash, origin, leaf, domains)
            .prepare::<_, _, _, sync::Replace, _, E, 16>(ingress, Root, app, set, driver)
    }

    pub(crate) fn activate<R>(&self, act: &Activation<'_, 'd, route::KeyTag<ID>, R>) -> Admission {
        let token = act.connection();
        let ready = act.ready();
        let index = reply::raw::LaneIndex::from_conn(token.lane());
        if let Some(conn) = self.routes.get(index.get())
            && conn.bind(token, ready) == Bind::Bound
        {
            sealed::responses(self, index).bind_retire(ready);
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
    ) -> Option<Lane<'_, 's, 'd>> {
        let index = self.routes.mark_ready(token)?;
        let lane = sealed::responses(self, index);
        lane.activate();
        region.borrow_mut(&self.activity.failures).clear(lane);
        self.activity.wake_all();
        Some(lane)
    }

    pub(crate) fn withdraw(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        cause: Closing<&client::Recorded<'d>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Lane<'_, 's, 'd>> {
        let index = self.routes.close(token, cause)?;
        let lane = sealed::responses(self, index);
        lane.deactivate(region);
        Some(lane)
    }

    fn expire(
        &self,
        reply: Admitted<'_, 's, 'd>,
        token: Id<'d, route::KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        if matches!(reply.retire_order(region), reply::order::State::Linked)
            && self.withdraw(token, Closing::Timeout, region).is_some()
        {
            self.activity.wake_all();
        }
    }

    pub(crate) fn try_lease(
        &self,
        region: &region::Token<region::Identity<'d>>,
    ) -> Option<(Slot<'_, 'd, ID>, ready::Target<'d>)> {
        while let Some((conn, target)) = sealed::pop(&self.routes) {
            let reps = self.lane(conn.connection());
            if matches!(conn.phase.get(), State::Shared)
                || is_drained(
                    reps.depth(region),
                    sealed::requests(self, reps.index()),
                    region,
                )
            {
                conn.phase.set(State::Exclusive);
                reps.suspend();
                return Some((conn, target));
            }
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

    #[cold]
    pub(crate) fn fail_reply(
        &self,
        cause: client::Failure,
        id: conn::Id<'d, route::KeyTag<ID>>,
        rule: close::Directive,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        close.request(rule);
        self.fail(id, cause, driver.region_token());
    }
}

impl<'storage, 'd: 'storage, const ID: u8, E, I, const EXPECTED: i64, const COUNT: usize>
    provider::Bind<'d, client::Node<ID, E, frame::Plan<I, EXPECTED, COUNT>>>
    for Port<'storage, 'd, ID>
where
    E: env::Spec<Wire = Identity> + 'd,
    <E::Transport as net::Transport>::Addr: Eq,
    I: Initial + Unpin + 'd,
{
    type Key = route::KeyTag<ID>;
    type Domains = <client::Node<ID, E> as Resource>::Domains;
    type Error = creation::Error;
    type Root<'port>
        = Pool<'port, 'd, ID, frame::Plan<I, EXPECTED, COUNT, &'port Self>, E>
    where
        Self: 'port,
        'd: 'port;

    fn bind<'port>(
        &'port self,
        (node, domains, seed): (
            client::Node<ID, E, frame::Plan<I, EXPECTED, COUNT>>,
            &'d mut Self::Domains,
            region::Seed<'d, <Self::Key as route::Identity>::Path>,
        ),
        driver: &mut driver::Local<'d>,
    ) -> Result<Self::Root<'port>, Self::Error>
    where
        'd: 'port,
    {
        self.try_bind(&node.config, node.init, node.plan, node.set, driver, (seed, domains))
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
const ADMISSION_TIMEOUT: Elapsed = Elapsed::new(RequestPhase::Admission);

pub(crate) fn is_drained<'d>(
    depth: Depth,
    reqs: queue::raw::Lane<'_, 'd, Buffer, ()>,
    region: &region::Token<region::Identity<'d>>,
) -> bool {
    depth == Depth::ZERO && reqs.is_empty(region)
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
