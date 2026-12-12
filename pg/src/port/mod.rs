impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    pub fn plan(
        database: crate::Config,
        config: config::Config<I::Policy, I::Installation>,
    ) -> Plan<I, ID> {
        Plan { database, config }
    }

    pub(crate) fn activate(&self, entry: &conn::Activation<'_, 'd, KeyTag<ID>>) -> Admission {
        let ready = entry.ready();
        let bound = match self.shared.slot(entry.lane()) {
            Some(slot) => slot.try_bind(entry.connection(), ready),
            None => Err(crate::error::resource_failure()),
        };
        match bound {
            Ok(()) => {
                self.lane(entry.lane()).bind_retire(ready);
                Admission::Attached
            }
            Err(cause) => {
                let reason = close::Directive::cut_final(cause);
                self.shared.fail(crate::Error::Connection(reason.reason()));
                Admission::Rejected(reason)
            }
        }
    }

    pub(super) fn is_idle<const INBOUND: bool>(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        region: &region::Token<region::Identity<'d>>,
    ) -> bool {
        let Some((slot, phase)) = self.shared.connection(token) else {
            return false;
        };
        match phase {
            Lifecycle::Ready {
                receiving: recv, ..
            } => (!INBOUND || !recv) && slot.is_settled(),
            Lifecycle::Handshaking | Lifecycle::Closing { .. } => {
                self.lane(token.lane()).depth(region) == order::Depth::ZERO
            }
        }
    }

    pub(crate) fn maintain(
        &self,
        work: Work<'_, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        if self.responses.maintain(work, region).is_some() {
            self.shared.signals.egress.notify();
        }
    }

    pub(crate) fn lane(&self, lane: conn::Lane<'d, KeyTag<ID>>) -> Orders<'_, 'd> {
        reply::raw::Arena::lane(raw::physical(self, lane))
    }

    pub(crate) fn retire(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        work: Work<'_, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> egress::Cleared {
        let Some(cause) = Slot::close_error(&self.shared, token) else {
            return egress::Cleared::Done;
        };
        let lane = self.lane(token.lane());
        loop {
            let Some(lease) = work.lease() else {
                return if lane.depth(region) == order::Depth::ZERO {
                    egress::Cleared::Done
                } else {
                    egress::Cleared::Retry
                };
            };
            let selected = reply::raw::Push::new(lane, region);
            if replies::Tag::fail(selected, lane, &cause).is_none() {
                drop(lease);
                return egress::Cleared::Done;
            }
            drop(lease.commit());
        }
    }

    pub(crate) fn drive_scram(
        &self,
        sink: &metadata::Queue<'_, 'd, requests::Frame<'d>>,
        region: &mut region::Token<region::Identity<'d>>,
        scram: &mut scram::Scram,
    ) -> Result<(), crate::Error> {
        let Some(derive) = scram.deriving() else {
            return Ok(());
        };
        let Some(keys) = raw::Scram::poll(&self.shared, scram, derive.key(), region) else {
            return Ok(());
        };
        let mut frame = self.requests.control(Sensitivity::Secret)?;
        let mut out = encode::Writer::new(frame.spare());
        let result = out.sasl_final(derive, keys);
        Commit::commit(out.0);
        let sign = result?;
        let frame = Body::Owned(frame).try_complete()?;
        scram.await_final(sign);
        requests::try_insert(sink, region, frame)
    }

    fn notify_frame(&self) {
        if self.requests.frames.available() != 0 {
            self.shared.signals.frames.notify();
        }
    }

    fn admission(&self) -> Option<&wait::Notifier<'d>> {
        (self.responses.inflight().get() < self.inflight_limit.get()
            || matches!(self.responses.work(), reply::Work::Pending))
        .then_some(&self.shared.signals.egress)
    }

    pub(crate) fn progress(&self) -> ControlFlow<()> {
        self.notify_frame();
        let shared = &self.shared;
        if matches!(self.responses.work(), reply::Work::Pending)
            || shared.signals.ready.is_pending()
            || !shared.index.transactions.is_empty()
            || shared.notifications.waiters.is_pending()
            || self.admission().is_some_and(wait::Notifier::is_pending)
            || shared.signals.frames.is_pending()
        {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    pub(crate) fn poll_idle<'target>(
        &'target self,
        target: Transaction<'d, ID>,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        cx: &Context<'_, 'd>,
    ) -> Poll<Result<(), crate::reply::Error<'d, ID>>> {
        let entry = self.shared.held(target).ok_or(crate::Error::Closed)?;
        if entry.slot().is_settled() {
            return Poll::Ready(Ok(()));
        }
        entry
            .try_register(waiter, cx)
            .map_err(crate::reply::Error::Wait)?;
        Poll::Pending
    }

    pub(crate) fn deactivate(
        &self,
        drain: conn::Retired<'d, KeyTag<ID>, logic::Session<'_, 'd, I, ID>>,
    ) {
        let token = drain.connection();
        self.shared.wake_all();
        let Some((slot, phase)) = self.shared.connection(token) else {
            return;
        };
        let phase = match phase {
            Lifecycle::Closing { .. } => {
                slot.phase.set(None);
                return;
            }
            Lifecycle::Handshaking => Retirement::Handshaking,
            Lifecycle::Ready { access, .. } => match access {
                Kind::Shared => Retirement::Shared,
                Kind::Reserved => Retirement::Reserved,
                Kind::Held => Retirement::Held,
                Kind::Finalizing => Retirement::Finalizing,
                Kind::Draining => Retirement::Draining,
            },
        };
        self.shared.signals.record_fatal(crate::Error::Retirement {
            slot: token.index(),
            phase,
        });
    }
}

mod node;
pub use node::Node;

type Link<const ID: u8, M> = plan::Plan<KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT, M>;

type Connector<
    'w,
    'port,
    'd,
    I,
    const ID: u8,
    E,
    X = side::Enabled<&'port registry::Table<'d, Payload, KeyTag<ID>>>,
    F = failures::Root,
> = Machine<
    'w,
    'd,
    KeyTag<ID>,
    logic::Session<'port, 'd, I, ID>,
    service::Pool<
        'd,
        KeyTag<ID>,
        <E as env::Spec>::Transport,
        sync::Replace,
        <<E as env::Spec>::Transport as net::Transport>::Addr,
        16,
        discover::Silent<CONNECTOR_CONNECTION_LIMIT>,
    >,
    E,
    X,
    F,
>;

impl<'d, I, const ID: u8, E> provider::Bind<'d, Prepared<ID, E>> for Port<'d, I, ID>
where
    I: Instance<Installation = plan::Side>,
    E: env::Spec<Wire = Identity> + 'd,
    <E::Transport as net::Transport>::Addr: Eq,
{
    type Key = KeyTag<ID>;
    type Domains = <Node<I, ID, E> as Resource>::Domains;
    type Error = creation::Error;
    type Root<'port>
        = Connector<'d, 'port, 'd, I, ID, E>
    where
        Self: 'port,
        'd: 'port;

    fn bind<'port>(
        &'port self,
        (pending, domains, seed): (
            Prepared<ID, E>,
            &'d mut Self::Domains,
            region::Seed<'d, <Self::Key as route::Identity>::Path>,
        ),
        driver: &mut driver::Local<'d>,
    ) -> Result<Self::Root<'port>, Self::Error>
    where
        'd: 'port,
    {
        let app = logic::Session {
            port: self,
            codec: pending.protocol,
        };
        let hash = random::HashState::new(driver, health::Domain::for_id(ID));
        let (origin, leaf) = seed.split();
        pending
            .plan
            .bind(Identity, hash, origin, leaf, domains)
            .prepare::<_, _, _, _, sync::Replace, _, E, 16>(
                pending.ingress,
                failures::Root,
                app,
                side::Enabled::new(&self.lifecycle.cancel),
                pending.set,
                driver,
            )
    }
}
pub struct Configured<I>(PhantomData<fn() -> I>);

impl<I: Instance> Instance for Configured<I> {
    type Queries = I::Queries;
    type Policy = I::Policy;
    type Installation = plan::Standard;
    const MIN_REQUEST_BYTES: usize = I::MIN_REQUEST_BYTES;
}

pub trait Instance {
    type Queries: schema::QuerySet;
    type Policy: ready::Policy;
    type Installation: Installation;
    const MIN_REQUEST_BYTES: usize = 0;
}
impl<Q: schema::QuerySet> Instance for Q {
    type Queries = Q;
    type Policy = ready::RoundRobin;
    type Installation = plan::Side;
}
impl<Q: schema::QuerySet, P: ready::Policy> Instance for (Q, P) {
    type Queries = Q;
    type Policy = P;
    type Installation = plan::Side;
}

pub mod config;
pub(crate) mod notify;
pub(crate) mod raw;
pub mod ready;
pub mod replies;
#[doc(hidden)]
pub mod requests;
pub mod sessions;
use crate::{
    api,
    port::{
        ready::targets::Transaction,
        replies::groups,
        requests::{Body, cancel::Payload},
    },
    protocol::{encode, logic, scram},
    schema,
};
use cartel_core::{
    deadline,
    frame::Sensitivity,
    reply::{self, layout, order, usage},
};
use config::setup::{Installation, Plan, Prepared};
use dope::{
    core::{
        client::{self, provider},
        driver::{self, route, route::KeyTag, schedule::app::Work, settings::Resource},
        executor::task::{context::Context, wait},
    },
    manifold::{
        app::{Maintain, Park, creation, env},
        client::{
            app::{Admission, Stop},
            close,
            conn::{self, engine::Machine},
            side::{self, registry},
        },
        network::{
            client::topology::plan,
            conn::egress::{self, metadata},
            wire::Identity,
        },
        service::{self, bindings::failures, discover, health, sync},
    },
    net,
    runtime::random,
};
use o3::{
    alloc,
    base::cell::region,
    buffer::{hold::limits, pool::CreateError, write::Commit},
    depot,
};
use sessions::{
    Shared, Step,
    peers::{Kind, Lifecycle, Slot},
};
use std::{marker::PhantomData, ops::ControlFlow, pin, task::Poll};

type Row<'d, const ID: u8> = depot::raw::Node<Slot<'d, ID>>;
type Responses<'d> = reply::raw::Arena<
    'd,
    crate::ReplyRow<'d>,
    usage::Counted,
    replies::ReplyFailure<'d>,
    replies::Tag<'d>,
>;
type Registration<'p, 'd, const N: usize = 0> = reply::raw::Receiver<&'p Responses<'d>, N>;

pub(super) const CONNECTOR_CONNECTION_LIMIT: usize = u32::MAX as usize;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Build {
    Runtime(alloc::Error),
    Requests(alloc::Exhausted),
    RequestFrame { minimum: usize, actual: usize },
    Cancel(alloc::Error),
    CancelBuffer(CreateError),
    Queue(alloc::Error),
    Replies(alloc::Error),
    GroupRecords(alloc::Exhausted),
    GroupRecordPool(alloc::Error),
    GroupOwners(alloc::Error),
    GroupBytes(alloc::Exhausted),
}

type Endpoints<A> = service::Snapshot<service::Endpoint<A, A>>;

pub struct Port<'d, I: Instance, const ID: u8 = 0> {
    pub(super) shared: Shared<'d, ID, I::Policy>,
    pub(super) lifecycle: <I::Installation as Installation>::Control<'d, ID>,
    pub(super) deadline: deadline::Source<'d>,
    pub(super) retention_headroom: limits::Bound,
    inflight_limit: layout::Entries,
    pub(crate) requests: requests::Storage<'d, I>,
    responses: Responses<'d>,
    pub(crate) diagnostics: Option<groups::raw::Access<'d>>,
}

impl<'port, 'd, I: Instance + 'port, const ID: u8> client::Provider<'d> for &'port Port<'d, I, ID> {
    type Client<'app>
        = api::Client<'app, 'port, 'd, I, ID>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (source, bound) = context.into_parts();
        api::Client {
            port: *source.get_ref(),
            bound,
            target: api::Pooled,
            input: (),
        }
    }
}

impl<I: Instance, const ID: u8> Drop for Port<'_, I, ID> {
    fn drop(&mut self) {
        if let Some(groups) = &self.diagnostics {
            groups.drain(&mut self.responses);
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Disposition {
    Reconnect,
    Permanent,
}

/// A matching connection whose application state has not entered retirement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Retirement {
    Handshaking,
    Shared,
    Reserved,
    Held,
    Finalizing,
    Draining,
}

type Orders<'a, 'd> = reply::raw::Lane<
    'a,
    'd,
    crate::ReplyRow<'d>,
    usage::Counted,
    replies::ReplyFailure<'d>,
    replies::Tag<'d>,
>;

impl<'d, I: Instance, const ID: u8> Maintain<'d> for &Port<'d, I, ID> {
    fn park(self, Park { work, regions }: Park<'_, '_, 'd>) {
        self.notify_frame();
        let shared = &self.shared;
        if work.remaining() >= 6 {
            self.maintain(work, &mut regions.0);
            shared.signals.ready.flush(work);
            shared.index.flush(work);
            shared.notifications.waiters.flush(work);
            self.admission()
                .into_iter()
                .for_each(|egress| egress.flush(work));
            shared.signals.frames.flush(work);
            return;
        }
        let first = match work.remaining() {
            1..6 => {
                let first = shared.next.get();
                shared.next.set(first.next());
                first
            }
            _ => Step::Retire,
        };
        let mut step = first;
        loop {
            match step {
                Step::Retire => self.maintain(work, &mut regions.0),
                Step::Ready => shared.signals.ready.flush(work),
                Step::Transaction => shared.index.flush(work),
                Step::Notification => shared.notifications.waiters.flush(work),
                Step::Admission => self
                    .admission()
                    .into_iter()
                    .for_each(|egress| egress.flush(work)),
                Step::Frame => shared.signals.frames.flush(work),
            }
            step = step.next();
            if step == first {
                break;
            }
        }
    }
}

impl<I: Instance, const ID: u8> Stop for &Port<'_, I, ID> {
    fn stop(self) {
        self.shared.wake_all();
    }
}
