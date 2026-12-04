use crate::port::ready::targets::Transaction;
use dope::manifold::app::{Maintain, Park};
use dope::manifold::client::app::Stop;
use dope::{
    core::{client::provider, driver},
    manifold::{
        app::{creation, env},
        client::{conn::engine::Machine, session::ingress, side},
        network::{client::topology::plan, wire::Identity},
        service::{self, bindings::failures, discover, health, sync},
    },
    net,
    runtime::random,
};

impl<'d, Q: schema::QuerySet, const ID: u8> Port<'d, Q, ID> {
    pub fn plan<P: ready::Policy>(
        database: crate::Config,
        config: config::Config<P>,
    ) -> Plan<(Q, P), ID> {
        Plan { database, config }
    }
}
impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    pub fn try_bind<'port, E>(
        &'port self,
        protocol: crate::protocol::Codec,
        ingress: ingress::Plan<ingress::Local>,
        plan: plan::Plan<KeyTag<ID>, { CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
        set: service::Snapshot<
            service::Endpoint<
                <E::Transport as net::Transport>::Addr,
                <E::Transport as net::Transport>::Addr,
            >,
        >,
        driver: &mut driver::Local<'d>,
    ) -> Result<<Self as provider::Bind<'d, Prepared<ID, E>>>::Root<'port>, creation::Error>
    where
        I: 'port,
        E: env::Spec<Wire = Identity> + 'd,
        <E::Transport as net::Transport>::Addr: Eq,
    {
        let app = logic::Session {
            port: self,
            codec: protocol,
        };
        let hash = random::HashState::new(driver, health::Domain::for_id(ID));
        let pool = plan
            .bind(Identity, hash)
            .prepare::<_, _, _, _, sync::Replace, _, E, 16>(
                ingress,
                failures::Root,
                app,
                side::Enabled::new(&self.lifecycle.cancel),
                set,
                driver,
            )?;
        Ok(pool)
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

    pub(super) fn depth(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Option<order::Depth> {
        self.shared.connection(token)?;
        Some(self.lane(token.lane()).depth(region))
    }

    pub(super) fn is_idle<const INBOUND: bool>(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> bool {
        let Some(slot) = self.shared.connection(token) else {
            return false;
        };
        (!INBOUND || !slot.is_receiving())
            && slot.is_settled()
            && self.lane(token.lane()).depth(region).get() == 0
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
        let index = reply::raw::LaneIndex::from_conn(lane);
        // SAFETY: this Port admitted and privately retains both physical lane extents.
        reply::raw::Arena::lane(unsafe { depot::raw::Proof::new((&self.responses, index)) })
    }

    pub(crate) fn retire(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        work: Work<'_, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> egress::Cleared {
        let Some(cause) = self.shared.close_error(token) else {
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
        // SAFETY: the native connection retains this same Port's admitted SCRAM slot.
        let Some(keys) = scram::Runtime::poll(
            unsafe { depot::raw::Proof::new((&self.shared.scram, scram.slot)) },
            derive.key(),
            self.shared.database.password().as_bytes(),
            region,
            &self.shared,
        ) else {
            return Ok(());
        };
        let mut frame = self.requests.control(Sensitivity::Secret)?;
        let mut out = encode::Writer(frame.spare());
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

    pub(crate) fn progress(&self) -> ControlFlow<()> {
        self.notify_frame();
        let shared = &self.shared;
        if matches!(self.responses.work(), reply::Work::Pending)
            || shared.signals.ready.is_pending()
            || shared.transactions.is_pending()
            || shared.notifications.waiters.is_pending()
            || shared.signals.egress.is_pending()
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
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<(), crate::reply::Error<'d, ID>>> {
        let entry = self.shared.held(target).ok_or(crate::Error::Closed)?;
        if entry.slot().is_settled()
            && self.lane(target.conn.lane()).depth(cx.region_token()).get() == 0
        {
            return Poll::Ready(Ok(()));
        }
        entry
            .try_register(target, waiter, cx)
            .map_err(crate::reply::Error::Wait)?;
        Poll::Pending
    }

    pub(crate) fn deactivate(
        &self,
        drain: conn::Retired<'d, KeyTag<ID>, logic::Session<'_, 'd, I, ID>>,
    ) {
        let token = drain.connection();
        self.shared.wake_all();
        let Some(slot) = self.shared.connection(token) else {
            return;
        };
        if let Err(phase) = slot.try_retire() {
            self.shared.fail(crate::Error::Retirement {
                slot: token.index(),
                phase,
            });
        }
    }
}

impl<'d, I, const ID: u8, E> provider::Bind<'d, Prepared<ID, E>> for Port<'d, I, ID>
where
    I: Instance,
    E: env::Spec<Wire = Identity> + 'd,
    <E::Transport as net::Transport>::Addr: Eq,
{
    type Error = creation::Error;
    type Root<'port>
        = Machine<
        'd,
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
            discover::Silent<{ CONNECTOR_CONNECTION_LIMIT }>,
        >,
        E,
        side::Enabled<&'port registry::Registry<'d, Payload, KeyTag<ID>>>,
    >
    where
        Self: 'port,
        'd: 'port;

    fn bind<'port>(
        &'port self,
        Prepared {
            protocol,
            ingress,
            plan,
            set,
        }: Prepared<ID, E>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self::Root<'port>, Self::Error>
    where
        'd: 'port,
    {
        self.try_bind(protocol, ingress, plan, set, driver)
    }
}
mod node;
pub use node::Node;
pub trait Instance {
    type Queries: schema::QuerySet;
    type Policy: ready::Policy;
}
impl<Q: schema::QuerySet> Instance for Q {
    type Queries = Q;
    type Policy = ready::RoundRobin;
}
impl<Q: schema::QuerySet, P: ready::Policy> Instance for (Q, P) {
    type Queries = Q;
    type Policy = P;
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
    port::{replies::groups, requests::Body},
    protocol::{encode, logic, scram},
    schema,
};
use cartel_core::{
    deadline,
    frame::Sensitivity,
    queue,
    reply::{self, layout, order, usage},
};
use config::setup::{Plan, Prepared};
use dope::{
    core::{
        client,
        driver::{route::KeyTag, schedule::app::Work},
        executor::task::{context::Context, wait},
    },
    manifold::{
        client::{app::Admission, close, conn, side::registry},
        network::conn::egress::{self, metadata},
    },
};
use o3::{
    alloc,
    base::cell::region,
    buffer::{pool::CreateError, write::Commit},
    depot,
};
use requests::cancel::{Payload, Storage};
use sessions::{Shared, Step};
use std::{ops::ControlFlow, pin, task::Poll};

pub(super) const CONNECTOR_CONNECTION_LIMIT: usize = u32::MAX as usize;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Build {
    Runtime(alloc::Error),
    Requests(alloc::Exhausted),
    Cancel(alloc::Error),
    CancelBuffer(CreateError),
    Queue(alloc::Error),
    QueueDomain(queue::Mismatch),
    Replies(alloc::Error),
    GroupRecords(alloc::Exhausted),
    GroupRecordPool(alloc::Error),
    GroupOwners(alloc::Error),
    GroupBytes(alloc::Exhausted),
}

pub(super) struct Cancel<'d, const ID: u8> {
    pub(super) cancel: registry::Registry<'d, Payload, KeyTag<ID>>,
    pub(super) buffer: Storage,
}

type Responses<'d> = reply::raw::Arena<
    'd,
    replies::Row<'d>,
    usage::Counted,
    replies::ReplyFailure<'d>,
    replies::Tag<'d>,
>;
type Registration<'p, 'd, const N: usize = 0> = reply::raw::Receiver<&'p Responses<'d>, N>;

pub struct Port<'d, I: Instance, const ID: u8 = 0> {
    pub(super) shared: Shared<'d, ID, I::Policy>,
    pub(super) lifecycle: Cancel<'d, ID>,
    pub(super) deadline: deadline::Source<'d>,
    pub(super) retention_headroom: usize,
    inflight_limit: layout::Entries,
    pub(crate) requests: requests::Storage<'d>,
    responses: Responses<'d>,
    pub(crate) diagnostics: Option<groups::Access<'d>>,
}

impl<'port, 'd: 'port, I: Instance + 'port, const ID: u8> client::Provider<'d>
    for &'port Port<'d, I, ID>
{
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
        for index in 0..self.responses.capacity().get() {
            // SAFETY: the loop enumerates this original reply owner's admitted lanes.
            let index = unsafe { depot::raw::Compact::from_raw(index) };
            loop {
                // SAFETY: no client or native view survives this exclusive Port destruction.
                let Some(tag) = reply::raw::Arena::pop_tag(unsafe {
                    depot::raw::Proof::new((&mut self.responses, index))
                }) else {
                    break;
                };
                if let Some(tag) = tag {
                    let lane = reply::raw::Arena::lane(unsafe {
                        depot::raw::Proof::new((&self.responses, index))
                    });
                    tag.release(lane);
                }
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

type Orders<'a, 'd> = reply::raw::Lane<
    'a,
    'd,
    replies::Row<'d>,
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
            shared.transactions.flush(work);
            shared.notifications.waiters.flush(work);
            shared.signals.egress.flush(work);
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
                Step::Transaction => shared.transactions.flush(work),
                Step::Notification => shared.notifications.waiters.flush(work),
                Step::Admission => shared.signals.egress.flush(work),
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
