impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    pub fn plan(
        database: crate::Config,
        config: config::Config<I::Policy, I::Installation>,
    ) -> Plan<I, ID> {
        Plan { database, config }
    }

    pub(crate) fn activate(&self, entry: &conn::Activation<'_, 'd, KeyTag<ID>>) -> Admission {
        let ready = entry.ready();
        let cause = match self.shared.slot(entry.lane()) {
            Some(slot) => match slot.try_bind(entry.connection(), ready) {
                Ok(()) => {
                    self.responses.lane(slot.lane).bind_retire(ready);
                    return Admission::Attached;
                }
                Err(cause) => cause,
            },
            None => crate::error::resource(),
        };
        let reason = close::Directive::cut_final(cause);
        self.shared.fail(crate::Error::Connection(reason.reason()));
        Admission::Rejected(reason)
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
                self.responses.lane(slot.lane).depth(region) == order::Depth::ZERO
            }
        }
    }

    pub(crate) fn maintain(
        &self,
        work: Work<'_, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        if self.responses.maintain(work, region).is_some() {
            self.shared.signals().egress.notify();
        }
    }

    pub(crate) fn retire(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        work: Work<'_, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> egress::Cleared {
        let Some((slot, Lifecycle::Closing { cause, .. })) = self.shared.connection(token) else {
            return egress::Cleared::Done;
        };
        let lane = self.responses.lane(slot.lane);
        loop {
            let Some(lease) = work.lease() else {
                return if lane.depth(region) == order::Depth::ZERO {
                    egress::Cleared::Done
                } else {
                    egress::Cleared::Retry
                };
            };
            let selected = store::Push::new(lane, region);
            if replies::Tag::fail(selected, self, &cause).is_none() {
                drop(lease);
                return egress::Cleared::Done;
            }
            drop(lease.commit());
        }
    }

    fn notify_frame(&self) {
        if self.requests.frames.0.available() != 0 {
            self.shared.signals().frames.notify();
        }
    }

    fn admission(&self) -> Option<&Notifier<'d>> {
        (self.responses.inflight().get() < self.watches.len()
            || matches!(self.responses.work(), reply::Work::Pending))
        .then_some(&self.shared.signals().egress)
    }

    pub(crate) fn progress(&self) -> ControlFlow<()> {
        self.notify_frame();
        let shared = &self.shared;
        if matches!(self.responses.work(), reply::Work::Pending)
            || shared.signals().ready.is_pending()
            || shared.index.has_waiters()
            || shared.notifications.waiters.is_pending()
            || self.admission().is_some_and(Notifier::is_pending)
            || shared.signals().frames.is_pending()
        {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    pub(crate) fn poll_idle<'target>(
        &'target self,
        target: Transaction<'d, ID>,
        waiter: pin::Pin<&Waiter<'target, 'd>>,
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
                slot.retire();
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
        self.shared
            .signals()
            .record_fatal(crate::Error::Retirement {
                slot: token.index(),
                phase,
            });
    }
}

mod node;
pub use node::Node;

type Link<const ID: u8, M> = plan::Plan<KeyTag<ID>, CONN_LIMIT, M>;

type Connector<
    'w,
    'port,
    'd,
    I,
    const ID: u8,
    E,
    X = side::Enabled<&'port registry::Table<'d, data::Frame<Wipe>, KeyTag<ID>>>,
    F = failures::Root,
> = engine::Machine<
    'w,
    'd,
    engine::Bundle<
        KeyTag<ID>,
        logic::Session<'port, 'd, I, ID>,
        service::Pool<
            'd,
            KeyTag<ID>,
            <E as env::Spec>::Transport,
            sync::Replace,
            <<E as env::Spec>::Transport as net::Transport>::Addr,
            16,
            discover::Silent<CONN_LIMIT>,
        >,
        E,
        X,
        F,
    >,
>;

impl<'d, I, const ID: u8, E> provider::Bind<'d, Prepared<'d, ID, E>> for Port<'d, I, ID>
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
        (pending, domains): (Prepared<'d, ID, E>, &'d mut Self::Domains),
        driver: &mut driver::Local<'d>,
    ) -> Result<Self::Root<'port>, Self::Error>
    where
        'd: 'port,
    {
        let app = logic::Session {
            port: self,
            codec: pending.protocol,
        };
        pending
            .plan
            .bind_local(Identity, driver, pending.grant, domains)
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
mod sealed;
pub use sealed::read::Read;
pub(crate) use sealed::{
    Mode, Receiving,
    scram::{Handshake, Scram},
    start::Start,
};
pub mod ready;
pub mod replies;
#[doc(hidden)]
pub mod requests;
pub mod sessions;
use crate::{
    api,
    port::{ready::targets::Transaction, replies::groups, requests::cancel::Wipe},
    protocol::logic,
    schema,
};
use cartel_core::{
    deadline, queue,
    reply::{self, order, store, usage},
};
use config::setup::{Installation, Plan, Prepared};
use dope::{
    core::{
        client::{self, provider},
        driver::{
            self,
            route::KeyTag,
            schedule::{app::Work, clock::timer::Alarm, ready::wake::Address},
            settings::Resource,
        },
    },
    manifold::{
        app::{Maintain, Park, creation, env},
        client::{
            app::{Admission, Stop},
            close,
            conn::{self, engine},
            side::{self, registry},
        },
        network::{client::topology::plan, conn::egress, wire::Identity},
        service::{self, bindings::failures, discover, sync},
    },
    net::{self, link::egress::data},
};
use dope_fiber::task::{
    context::Context,
    wait::{Notifier, Waiter},
};
use o3::{
    alloc,
    base::cell::region,
    buffer::{hold::limits, pool::CreateError},
    depot::{
        self,
        arena::pool,
        queue::{links, links::wait},
    },
};
use sessions::{
    Shared, Step,
    peers::{Kind, Lifecycle, Slot},
};
use std::{marker::PhantomData, ops::ControlFlow, pin, task::Poll};

type Publisher<'d> = wait::Publisher<Alarm<'d>, Address<'d>>;
use crate::{Path, Responses};
type LaneKey<'d, const ID: u8> = links::raw::Key<'d, Path<ID>>;
type State<'d, const ID: u8> = region::Value<region::Identity<'d, 1>, groups::Collector<'d, ID>>;
type Owner<'a, 'd, const ID: u8> = pool::raw::Shared<'a, State<'d, ID>>;
type Row<'d, const ID: u8> = depot::raw::Node<Slot<'d, ID>>;

pub(super) const CONN_LIMIT: usize = u32::MAX as usize;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Build {
    Runtime(alloc::Error),
    Requests(alloc::Exhausted),
    RequestFrame { minimum: usize, actual: usize },
    Cancel(alloc::Error),
    CancelBuffer(CreateError),
    Queue(alloc::Error),
    QueueMismatch(queue::Mismatch),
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
    pub(crate) watches: Box<[Publisher<'d>]>,
    pub(crate) requests: requests::Outbound<'d, I, ID>,
    pub(crate) responses: Responses<'d, ID>,
    diagnostics: Option<groups::Access<'d, ID>>,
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
        if self.diagnostics.is_some() {
            let watches = self.watches.as_ref();
            let mut tags = self.responses.drain_tags();
            while let Some((tag, arena)) = tags.pop() {
                tag.release(arena, watches);
            }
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

type Orders<'a, 'd, const ID: u8> = store::Lane<
    'a,
    'd,
    crate::ReplyRow<'d>,
    usage::Counted,
    replies::ReplyFailure<'d>,
    replies::Tag<'d, ID>,
    false,
    1,
    Path<ID>,
>;

impl<'d, I: Instance, const ID: u8> Maintain<'d> for &Port<'d, I, ID> {
    fn park(self, Park { work, regions }: Park<'_, '_, 'd>) {
        self.notify_frame();
        let shared = &self.shared;
        if work.remaining() >= 6 {
            self.maintain(work, &mut regions.0);
            shared.signals().ready.flush(work);
            shared.index.flush(work);
            shared.notifications.waiters.flush(work);
            self.admission()
                .into_iter()
                .for_each(|egress| egress.flush(work));
            shared.signals().frames.flush(work);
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
                Step::Ready => shared.signals().ready.flush(work),
                Step::Transaction => shared.index.flush(work),
                Step::Notification => shared.notifications.waiters.flush(work),
                Step::Admission => self
                    .admission()
                    .into_iter()
                    .for_each(|egress| egress.flush(work)),
                Step::Frame => shared.signals().frames.flush(work),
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
