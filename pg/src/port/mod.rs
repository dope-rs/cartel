use crate::reply::server;
use crate::{
    api::{self, task::lease, traits::Sealed},
    port::replies::groups,
    protocol::{self, encode, logic, messages::Fe, scram},
    schema,
};
use cartel_core::{deadline, frame::Sensitivity, queue, reply};
use dope::core::driver::route::table::conn::Capacity;
use dope::{core::driver::schedule::ready::Target, manifold::client::app::Admission};
use dope::{
    core::{
        client::{self, provider},
        driver::{
            self,
            route::{self, KeyTag},
            schedule::app::{self, Work},
            settings::{self, claim, errors},
        },
        executor::task::{context::Context, wait},
    },
    manifold::{
        app::{creation, env},
        client::{
            attempt, close, conn, conn::engine::Machine, open, session::ingress, side,
            side::registry,
        },
        network::{client::topology::plan, conn::egress, wire::Identity},
        service::{self, bindings::failures, discover, health, sync},
        timing::Throughput,
    },
    net::{self, link::egress::data, tcp::Tcp},
    runtime::random,
};
use o3::depot::queue::indexed::fifo::store;
use o3::mem;
use o3::{
    alloc,
    base::{cell::region, marker::ThreadBound, num::bounded},
    buffer::{
        Residency, pool,
        pool::{CreateError, owners, state},
        write::Commit,
    },
    depot::{self, capacity, index::Initialized, queue::links},
};
use ready::Policy;
use reply::{layout, order, order::Depth, usage};
use requests::Body;
use std::ops::ControlFlow;
use std::{
    alloc::Layout,
    cell, iter,
    marker::{self, PhantomData},
    mem::{MaybeUninit, align_of, forget, needs_drop, size_of},
    num::{self, NonZero},
    pin,
    ptr::{self, NonNull},
    slice,
    task::Poll,
    time,
};
use zeroize::Zeroize;

pub mod config;
pub(crate) mod keys;
pub(crate) mod notify;
pub(crate) mod raw;
pub mod ready;
pub mod replies;
#[doc(hidden)]
pub mod requests;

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

pub struct Port<'d, I: Instance, const ID: u8 = 0> {
    pub(super) shared: Shared<'d, ID, I::Policy>,
    pub(super) lifecycle: Cancel<'d, ID>,
    pub(super) deadline: deadline::Source<'d>,
    pub(super) retention_headroom: usize,
    inflight_limit: layout::Entries,
    pub(crate) requests: requests::Storage<'d>,
    responses: reply::Arena<
        'd,
        replies::Row<'d>,
        usage::Counted,
        replies::ReplyFailure<'d>,
        replies::Tag<'d>,
    >,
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

impl<'d, Q: schema::QuerySet, const ID: u8> Port<'d, Q, ID> {
    pub fn plan<P: ready::Policy>(
        database: crate::Config,
        config: config::Config<P>,
    ) -> Plan<(Q, P), ID> {
        Plan { database, config }
    }
}

impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    pub(super) fn backpressure(&self, held: num::NonZero<usize>) -> crate::Error {
        crate::Error::Backpressure {
            inflight: self.responses.inflight(),
            transactions: held,
            cap: self.inflight_limit,
        }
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
}

impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    pub(crate) fn lane(&self, lane: conn::Lane<'d, KeyTag<ID>>) -> Orders<'_, 'd> {
        let index = reply::LaneIndex::from_conn(lane);
        // SAFETY: this Port admitted and privately retains both physical lane extents.
        reply::Arena::lane(unsafe { depot::raw::Proof::new((&self.responses, index)) })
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
            // SAFETY: this original selected lane retains its same exclusive region token.
            let Some((entry, end, signal)) = (unsafe { lane.select(region).parts() }) else {
                drop(lease);
                return egress::Cleared::Done;
            };
            match end {
                reply::raw::End::Drained => {
                    // SAFETY: this exact selected entry is drained; PG tags hold no payload on this entry.
                    let (_, tag, retired) = unsafe { entry.retire() };
                    if let Some(tag) = tag {
                        tag.release(lane);
                    }
                    if let Some(retired) = retired {
                        // SAFETY: this retirement came from the same original lane and is consumed once.
                        unsafe { lane.defer_retire(retired) };
                    }
                }
                reply::raw::End::Open => {
                    // SAFETY: close_error converts to a zero-resource Failed(crate::Error).
                    unsafe { end.fail_zero(&cause) };
                    entry.cancel_entry();
                    let (_, tag) = entry.take();
                    if let Some(tag) = tag {
                        tag.release(lane);
                    }
                    signal.notify();
                }
                reply::raw::End::Complete
                | reply::raw::End::Failed(_)
                | reply::raw::End::Draining
                | reply::raw::End::DrainingFailed(_) => {
                    let (_, tag) = entry.take();
                    if let Some(tag) = tag {
                        tag.release(lane);
                    }
                }
            }
            drop(lease.commit());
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
                let Some(tag) = reply::Arena::pop_tag(unsafe {
                    depot::raw::Proof::new((&mut self.responses, index))
                }) else {
                    break;
                };
                if let Some(tag) = tag {
                    let lane = reply::Arena::lane(unsafe {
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

type Snapshot<E> = service::Snapshot<
    service::Endpoint<
        <<E as env::Spec>::Transport as net::Transport>::Addr,
        <<E as env::Spec>::Transport as net::Transport>::Addr,
    >,
>;

impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    pub(crate) fn drive_scram(
        &self,
        sink: &egress::Queue<'_, 'd, requests::Frame<'d>>,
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
}

impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    pub fn try_bind<'port, E>(
        &'port self,
        protocol: crate::protocol::Codec,
        ingress: ingress::Plan<ingress::Local>,
        plan: plan::Plan<KeyTag<ID>, { CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
        set: Snapshot<E>,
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
            <E::Transport as net::Transport>::Addr,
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

impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    pub(crate) fn park(
        &self,
        work: Work<'_, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        self.notify_frame();
        let shared = &self.shared;
        if work.remaining() >= 6 {
            self.maintain(work, region);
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
                Step::Retire => self.maintain(work, region),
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
}

impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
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
}

impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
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

pub(crate) struct Shared<'d, const ID: u8, P: ready::Policy> {
    pub(crate) database: crate::Config,
    pub(crate) index: Index<'d, ID, P>,
    next: cell::Cell<Step>,
    transactions: Table<'d, ID>,
    pub(crate) notifications: notify::Queue<'d>,
    pub(crate) signals: Signals<'d, ID>,
    pub(crate) scram: scram::Runtime<'d, ID>,
}

impl<'d, const ID: u8, P: ready::Policy> Shared<'d, ID, P> {
    pub(crate) fn try_new(
        db: crate::Config,
        config: &config::Config<P>,
        driver: driver::Reference<'d>,
        proof: region::Identity<'d>,
    ) -> Result<Self, alloc::Error> {
        let caps = config.capacities();
        let cap = config.side().primary();
        let wait = wait::Capacity::new(caps.admission_waiters);
        let layouts = config.layouts();
        Ok(Self {
            database: db,
            index: Index::try_new(layouts.ready)?,
            next: cell::Cell::new(Step::Retire),
            transactions: Table::try_new(driver, cap)?,
            notifications: notify::Queue::try_new(
                driver,
                layouts.notifications,
                caps.notifications.bytes,
                wait,
                proof,
            )?,
            signals: Signals {
                cause: cell::Cell::new(None),
                egress: wait::Notifier::new(driver, wait),
                ready: wait::Notifier::new(driver, wait),
                frames: wait::Notifier::new(driver, wait),
            },
            scram: scram::Runtime::try_new(cap, proof)?,
        })
    }

    /// Operations can use prepared peers while another connection is opening.
    pub(crate) fn failure(&self) -> Option<crate::reply::Error<'d, ID>> {
        match self.signals.failure() {
            Some(crate::reply::Error::Open(_)) if self.index.count() != 0 => None,
            failure => failure,
        }
    }

    pub(crate) fn fail(&self, error: crate::Error) {
        self.signals.record_fatal(error);
        self.wake_all();
    }

    pub(crate) fn wake_ready(&self) {
        self.signals.ready.notify();
        self.signals.egress.notify();
    }

    pub(crate) fn try_close(
        &self,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        cause: &mut crate::Error,
        mode: Disposition,
    ) -> Option<Target<'d>> {
        Entry::lookup(self, conn.index().into_usize())?.close(conn, cause, mode)
    }

    pub(crate) fn reconnect(&self, conn: conn::Id<'d, route::KeyTag<ID>>, mut cause: crate::Error) {
        if let Some(wake) = self.try_close(conn, &mut cause, Disposition::Reconnect) {
            wake.wake();
        }
    }
}

pub(crate) struct Index<'d, const ID: u8, P: Policy> {
    slots: NonNull<Slot<'d, ID>>,
    layout: Layout,
    capacity: Capacity,
    pub(in crate::port) order: P::Order,
    live: cell::Cell<bounded::raw::U32<0, { route::SLOT_MASK as u32 }>>,
    pub(in crate::port) blockers: cell::Cell<bounded::raw::U32<0, { route::SLOT_MASK as u32 }>>,
    thread: marker::PhantomData<ThreadBound>,
}

pub(crate) struct Remaining<'a, 'd, const ID: u8, P: Policy> {
    pub(in crate::port) core: &'a Shared<'d, ID, P>,
    pub(super) next: Option<(links::Index, <P::Order as ready::raw::Order>::Rank)>,
    pub(super) end: <P::Order as ready::raw::Order>::End,
}

impl<'a, 'd, const ID: u8, P: Policy> Iterator for Remaining<'a, 'd, ID, P> {
    type Item = Listed<'a, 'd, ID, P>;

    fn next(&mut self) -> Option<Self::Item> {
        let (index, rank) = self.next?;
        // SAFETY: this cursor is consumed within the same exclusive admission turn.
        use ready::raw::Order as _;
        self.next = unsafe { self.core.index.order.following(index, rank, &self.end) };
        let slot = unsafe { self.core.index.values().get_unchecked(index.get()) };
        Some(Listed {
            ready: Ready {
                slot,
                proof: marker::PhantomData,
            },
            index,
            rank,
        })
    }
}

impl<'d, const ID: u8, P: Policy> Index<'d, ID, P> {
    pub(in crate::port) fn try_new(plan: ready::Plan<P>) -> Result<Self, alloc::Error> {
        use o3::alloc::raw::LayoutExt as _;
        use ready::raw::Order as _;
        let ptr = plan.allocation.try_allocate::<u8>()?;
        let count = plan.capacity.entries().get();
        let slots = ptr.cast::<Slot<'d, ID>>();
        // SAFETY: values start at offset zero, followed by this policy's admitted arrays.
        // Slot and schedule initialization do not exit early or re-enter the owner.
        for index in 0..count {
            unsafe { slots.add(index).write(Slot::new()) };
        }
        let order = unsafe { P::Order::install(ptr, count, plan.offsets) };
        Ok(Self {
            slots,
            layout: plan.allocation,
            capacity: plan.capacity,
            order,
            live: cell::Cell::new(bounded::raw::U32::exact::<0>()),
            blockers: cell::Cell::new(bounded::raw::U32::exact::<0>()),
            thread: marker::PhantomData,
        })
    }

    pub(in crate::port) fn values(&self) -> &[Slot<'d, ID>] {
        unsafe { slice::from_raw_parts(self.slots.as_ptr(), self.capacity.entries().get()) }
    }
}

impl<const ID: u8, P: Policy> Drop for Index<'_, ID, P> {
    fn drop(&mut self) {
        use o3::alloc::raw::LayoutExt as _;
        if needs_drop::<Slot<'_, ID>>() {
            let values =
                ptr::slice_from_raw_parts_mut(self.slots.as_ptr(), self.capacity.entries().get());
            unsafe { values.drop_in_place() };
        }
        // SAFETY: the sealed order contains only pointer/bitmap/hook metadata with no drop effect.
        unsafe { self.layout.deallocate(self.slots) };
    }
}

impl<'d, const ID: u8, P: Policy> Shared<'d, ID, P> {
    pub(crate) fn pick(&self) -> Option<Listed<'_, 'd, ID, P>> {
        use ready::raw::Order as _;
        let (index, rank) = self.index.order.pick()?;
        let slot = unsafe { self.index.values().get_unchecked(index.get()) };
        Some(Listed {
            ready: Ready {
                slot,
                proof: marker::PhantomData,
            },
            index,
            rank,
        })
    }

    pub(crate) fn try_ready(
        &self,
        id: conn::Id<'d, route::KeyTag<ID>>,
    ) -> Result<Entry<'_, 'd, ID, P>, protocol::Reason> {
        let entry =
            Entry::lookup(self, id.index().into_usize()).ok_or(protocol::Reason::PrepareReady)?;
        entry.slot().try_ready(id)?;
        entry.insert(0);
        // SAFETY: only Handshaking -> Ready succeeds above. That uncounted
        // resident makes live strictly smaller than this fixed connection domain.
        self.index
            .live
            .set(unsafe { bounded::raw::U32::from_proven(self.index.live.get().get() + 1) });
        self.wake_ready();
        if self.index.all_ready() {
            self.signals.clear_open();
        }
        Ok(entry)
    }
}

impl<'a, 'd, const ID: u8, P: Policy> Entry<'a, 'd, ID, P> {
    pub(crate) fn index(&self) -> links::Index {
        self.index
    }

    fn remove_live(self) {
        // SAFETY: the matching generation just left Ready for the first time.
        let live = &self.core.index.live;
        live.set(unsafe { bounded::raw::U32::from_proven(live.get().get() - 1) });
    }

    pub(super) fn remove_tx<const FINAL: bool>(
        self,
        conn: conn::Id<'d, route::KeyTag<ID>>,
        epoch: Generation,
    ) {
        self.remove_live();
        if !FINAL {
            // SAFETY: Reserved and Held retain one counted blocker; Finalizing already consumed it.
            let blockers = &self.core.index.blockers;
            blockers.set(unsafe { bounded::raw::U32::from_proven(blockers.get().get() - 1) });
        }
        self.wake_tx(conn, epoch);
    }

    pub(super) fn remove_ready(self, id: conn::Id<'d, route::KeyTag<ID>>, state: State) {
        match state {
            State::Reserved(epoch) | State::Held(epoch) => {
                return self.remove_tx::<false>(id, epoch);
            }
            State::Finalizing(epoch) => {
                return self.remove_tx::<true>(id, epoch);
            }
            State::Shared | State::Draining => {}
        }
        self.remove_live();
        if matches!(state, State::Shared)
            && let Some(listed) = self.listed()
        {
            listed.remove(self.core);
        }
        self.core.wake_ready();
    }
}

impl<'d, const ID: u8, P: Policy> Index<'d, ID, P> {
    pub(crate) fn count(&self) -> usize {
        self.live.get().into_usize()
    }
}

impl<'d, const ID: u8, P: Policy> Index<'d, ID, P> {
    pub(crate) fn all_ready(&self) -> bool {
        self.count() == self.capacity.entries().get()
    }
}

impl<'d, const ID: u8, P: Policy> Index<'d, ID, P> {
    pub(crate) fn blocking(&self) -> Option<NonZero<usize>> {
        NonZero::new(self.blockers.get().into_usize())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Entry<'a, 'd, const ID: u8, P: Policy> {
    pub(in crate::port) core: &'a Shared<'d, ID, P>,
    pub(in crate::port) index: links::Index,
}

pub struct Listed<'a, 'd, const ID: u8, P: Policy> {
    pub(in crate::port) ready: Ready<'a, 'd, ID, Sequence>,
    pub(in crate::port) index: links::Index,
    pub(in crate::port) rank: <P::Order as ready::raw::Order>::Rank,
}
impl<'a, 'd, const ID: u8, P: Policy> Entry<'a, 'd, ID, P> {
    pub(crate) fn from_source(
        source: depot::raw::Proof<(&'a Shared<'d, ID, P>, links::Index), capacity::Physical>,
    ) -> Self {
        let (core, index) = source.into_inner();
        Self { core, index }
    }

    pub(crate) fn slot(&self) -> &'a Slot<'d, ID> {
        // SAFETY: all entries come from checked lookup or this exact order's live cursor.
        unsafe { self.core.index.values().get_unchecked(self.index.get()) }
    }

    pub(in crate::port) fn listed(self) -> Option<Listed<'a, 'd, ID, P>> {
        use ready::raw::Order as _;
        let rank = unsafe { self.core.index.order.rank(self.index) }?;
        Some(Listed {
            ready: Ready {
                slot: self.slot(),
                proof: PhantomData,
            },
            index: self.index,
            rank,
        })
    }

    pub(super) fn insert(self, depth: usize) {
        use ready::raw::Order as _;
        // SAFETY: the successful slot transition admits this previously unlisted member.
        unsafe { self.core.index.order.insert(self.index, None, depth) };
    }
}

impl<'a, 'd, const ID: u8, P: Policy> Listed<'a, 'd, ID, P> {
    pub(crate) fn slot(&self) -> &'a Slot<'d, ID> {
        self.ready.slot
    }

    pub(super) fn remove(self, core: &'a Shared<'d, ID, P>) -> Entry<'a, 'd, ID, P> {
        use ready::raw::Order as _;
        // SAFETY: this consuming witness carries the exact current member and its rank.
        unsafe { core.index.order.remove(self.index, self.rank) };
        Entry {
            core,
            index: self.index,
        }
    }
}

const _: () = {
    use crate::port::ready::{LeastLoad, RoundRobin};
    assert!(size_of::<Entry<'static, 'static, 0, RoundRobin>>() == 2 * size_of::<usize>());
    assert!(size_of::<Listed<'static, 'static, 0, RoundRobin>>() == 2 * size_of::<usize>());
    assert!(size_of::<Listed<'static, 'static, 0, LeastLoad>>() == 2 * size_of::<usize>());
};

impl<'a, 'd, const ID: u8, P: Policy> Entry<'a, 'd, ID, P> {
    pub(crate) fn lookup(core: &'a Shared<'d, ID, P>, index: usize) -> Option<Self> {
        core.index.values().get(index)?;
        // SAFETY: the route slot capacity excludes the compact sentinel.
        let index = unsafe { <links::Index as depot::raw::Word>::from_offset(index) };
        Some(Self { core, index })
    }
}

type Pending = bounded::raw::U32<0, { u32::MAX / 2 + 1 }>;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Sync {
    Synced,
    Automatic(num::NonZero<u32>),
    Explicit(num::NonZero<u32>),
}

#[derive(Clone, Copy)]
pub(crate) struct Bound<'d, const ID: u8> {
    pub(in crate::port) token: conn::Id<'d, KeyTag<ID>>,
    pub(in crate::port) ready: Target<'d>,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(in crate::port) enum Lifecycle {
    Handshaking,
    Ready { access: Kind, receiving: bool },
    Closing { disposition: Disposition },
}

#[derive(Clone, Copy)]
#[repr(C)]
union Value {
    empty: (),
    sequence: Sequence,
    generation: Generation,
    failure: crate::Error,
}

impl Sync {
    fn is_synced(self) -> bool {
        matches!(self, Sync::Synced)
    }

    fn try_change(self, edge: requests::Boundary) -> Result<Option<Self>, crate::Error> {
        use requests::Boundary::{Begin, Close, Commit, External, Group, Open, Required};

        match (self, edge) {
            (Self::Synced, Close | Required | Begin | Commit | Group) => Ok(None),
            (Self::Automatic(_), Close | Required | Begin | Commit) => Ok(Some(Self::Synced)),
            (Self::Automatic(depth) | Self::Explicit(depth), Group) => {
                Err(crate::Error::GroupOpen { depth })
            }
            (Self::Synced, Open) => Ok(Some(Self::Automatic(num::NonZero::<u32>::MIN))),
            (Self::Automatic(depth), Open) => {
                let depth = depth
                    .checked_add(1)
                    .ok_or(crate::Error::RequestDepthOverflow { depth })?;
                Ok(Some(Self::Automatic(depth)))
            }
            (Self::Synced, External) => Ok(Some(Self::Explicit(num::NonZero::<u32>::MIN))),
            (Self::Explicit(depth), Close | Required | Begin | Commit) => {
                Err(crate::Error::RequestCloseDuringCopy { depth })
            }
            (Self::Explicit(depth), Open) => Err(crate::Error::RequestOpenDuringCopy { depth }),
            (Self::Automatic(depth), External) => Err(crate::Error::CopyDuringPipeline { depth }),
            (Self::Explicit(depth), External) => Err(crate::Error::CopyAlreadyOpen { depth }),
        }
    }
}

pub(crate) struct Slot<'d, const ID: u8> {
    bound: cell::Cell<MaybeUninit<Bound<'d, ID>>>,
    phase: cell::Cell<Option<Lifecycle>>,
    value: cell::UnsafeCell<Value>,
    pub(in crate::port) key: cell::UnsafeCell<mem::raw::Storage<Key>>,
    sync: cell::Cell<Sync>,
    batch: cell::Cell<replies::Batch>,
    pending: cell::Cell<Pending>,
}

/// One connection proven ready to accept a PostgreSQL request.
pub struct Ready<'a, 'd, const ID: u8, S = ()> {
    pub(in crate::port) slot: &'a Slot<'d, ID>,
    pub(in crate::port) proof: PhantomData<S>,
}

#[must_use = "a PostgreSQL reply sync transition must be committed or discarded"]
pub(crate) struct Permit<'a, 'd, const ID: u8> {
    ready: Ready<'a, 'd, ID>,
    /// None closes a batch on an already synced connection.
    change: Option<Sync>,
    current: replies::Batch,
}

impl<'a, 'd, const ID: u8, S> Ready<'a, 'd, ID, S> {
    pub(crate) fn connection(&self) -> conn::Id<'d, KeyTag<ID>> {
        // SAFETY: this Ready retains its initialized binding for this field copy.
        unsafe { (&*self.slot.bound.as_ptr()).assume_init_ref().token }
    }

    fn commit_sync<P: ready::Policy>(
        &self,
        core: &Shared<'d, ID, P>,
        change: Option<Sync>,
        batch: replies::Batch,
    ) {
        if let Some(change) = change {
            self.slot.sync.set(change);
            if !matches!(change, Sync::Synced) {
                return;
            }
        }
        self.slot.batch.set(batch.next());
        let count = self.slot.pending.get().get() + 1;
        // SAFETY: each future Sync retains a live order. Only the current
        // parsed Sync can outlive its orders, so the bounded count fits.
        self.slot
            .pending
            .set(unsafe { bounded::raw::U32::from_proven(count) });
        if change.is_some() {
            core.wake_ready();
        }
    }

    pub(crate) fn wake(self) {
        // SAFETY: copy the retained binding's wake target before calling it.
        let target = unsafe { (&*self.slot.bound.as_ptr()).assume_init_ref().ready };
        target.wake();
    }
}

impl<'a, 'd, const ID: u8> Ready<'a, 'd, ID> {
    pub(crate) fn try_finish(self) -> Result<Permit<'a, 'd, ID>, crate::Error> {
        match self.slot.sync.get() {
            Sync::Explicit(_) => {}
            Sync::Synced => return Err(crate::Error::CopyFinishWithoutStart),
            Sync::Automatic(depth) => {
                return Err(crate::Error::CopyFinishDuringPipeline { depth });
            }
        }
        Ok(self.permit(Some(Sync::Synced)))
    }

    fn permit(self, change: Option<Sync>) -> Permit<'a, 'd, ID> {
        Permit {
            current: self.slot.batch.get(),
            change,
            ready: self,
        }
    }
}

impl<'d, const ID: u8> Slot<'d, ID> {
    pub(in crate::port) fn try_retire(&self) -> Result<(), Retirement> {
        match self.phase.get() {
            Some(Lifecycle::Closing { .. }) => {
                self.phase.set(None);
                Ok(())
            }
            None => Ok(()),
            Some(Lifecycle::Handshaking) => Err(Retirement::Handshaking),
            Some(Lifecycle::Ready { access, .. }) => Err(match access {
                Kind::Shared => Retirement::Shared,
                Kind::Reserved => Retirement::Reserved,
                Kind::Held => Retirement::Held,
                Kind::Finalizing => Retirement::Finalizing,
                Kind::Draining => Retirement::Draining,
            }),
        }
    }

    pub(crate) fn is_receiving(&self) -> bool {
        matches!(
            self.phase.get(),
            Some(Lifecycle::Ready {
                receiving: true,
                ..
            })
        )
    }

    fn set_access(&self, access: Kind) {
        self.phase.set(Some(Lifecycle::Ready {
            access,
            receiving: self.is_receiving(),
        }));
    }

    fn access_value(&self, kind: Kind) -> State {
        match kind {
            Kind::Shared => State::Shared,
            Kind::Reserved => {
                // SAFETY: Reserved publishes the generation initialized by commit.
                State::Reserved(unsafe { (*self.value.get()).generation })
            }
            Kind::Held => {
                // SAFETY: Held retains that same committed generation.
                State::Held(unsafe { (*self.value.get()).generation })
            }
            Kind::Finalizing => {
                // SAFETY: Finalizing retains that same committed generation.
                State::Finalizing(unsafe { (*self.value.get()).generation })
            }
            Kind::Draining => State::Draining,
        }
    }

    fn start_close(&self, cause: &crate::Error, fate: Disposition) {
        self.sync.set(Sync::Synced);
        self.pending.set(Pending::exact::<0>());
        // SAFETY: key borrows end within PID lookup or packet admission. Drop the
        // installed secret in its physical slot before publishing Closing.
        unsafe { *self.key.get() = mem::raw::Storage::new(()) };
        // SAFETY: no value loan survives this synchronous owner transition.
        unsafe { (*self.value.get()).failure = *cause };
        self.phase
            .set(Some(Lifecycle::Closing { disposition: fate }));
    }

    pub(in crate::port) fn snapshot(&self) -> Option<(Bound<'d, ID>, Lifecycle)> {
        let phase = self.phase.get()?;
        // SAFETY: bind initializes the binding before publishing a live phase.
        // Retirement leaves it initialized until the next binding replaces it.
        Some((unsafe { self.bound.get().assume_init() }, phase))
    }

    pub(in crate::port) fn failure(
        proof: depot::raw::Proof<&Self, Initialized<crate::Error>>,
    ) -> crate::Error {
        // SAFETY: Closing is published only after its exact failure is initialized.
        unsafe { (*proof.into_inner().value.get()).failure }
    }

    pub(crate) fn new() -> Self {
        Self {
            bound: cell::Cell::new(MaybeUninit::uninit()),
            phase: cell::Cell::new(None),
            value: cell::UnsafeCell::new(Value { empty: () }),
            key: cell::UnsafeCell::new(mem::raw::Storage::new(())),
            sync: cell::Cell::new(Sync::Synced),
            batch: cell::Cell::new(replies::Batch::INITIAL),
            pending: cell::Cell::new(Pending::exact::<0>()),
        }
    }

    pub(crate) fn try_bind(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        ready: Target<'d>,
    ) -> Result<(), close::Reason> {
        if self.phase.get().is_some() {
            return Err(crate::error::resource_failure());
        }
        self.batch.set(replies::Batch::INITIAL);
        self.bound.set(MaybeUninit::new(Bound { token, ready }));
        self.phase.set(Some(Lifecycle::Handshaking));
        Ok(())
    }

    pub(crate) fn try_ready(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Result<(), protocol::Reason> {
        if self.current(token).is_none()
            || !matches!(self.phase.get(), Some(Lifecycle::Handshaking))
        {
            return Err(protocol::Reason::PrepareReady);
        }
        // SAFETY: Handshaking has no value borrower; initialize before Ready publication.
        unsafe { (*self.value.get()).sequence = Sequence::INITIAL };
        self.phase.set(Some(Lifecycle::Ready {
            access: Kind::Shared,
            receiving: false,
        }));
        Ok(())
    }

    fn current(&self, token: conn::Id<'d, KeyTag<ID>>) -> Option<Bound<'d, ID>> {
        let (bound, _) = self.snapshot()?;
        (bound.token == token).then_some(bound)
    }

    pub(in crate::port) fn is_settled(&self) -> bool {
        self.pending.get().get() == 0 && self.sync.get().is_synced()
    }

    pub(crate) fn barriers(&self) -> usize {
        self.pending.get().into_usize() + usize::from(!self.sync.get().is_synced())
    }

    pub(in crate::port) fn auto_sync(&self) -> Option<Permit<'_, 'd, ID>> {
        (matches!(self.phase.get(), Some(Lifecycle::Ready { .. }))
            && matches!(self.sync.get(), Sync::Automatic(_)))
        .then(|| {
            Ready {
                slot: self,
                proof: PhantomData,
            }
            .permit(Some(Sync::Synced))
        })
    }
}

impl<'d, const ID: u8, P: ready::Policy> Shared<'d, ID, P> {
    pub(in crate::port) fn slot(&self, lane: conn::Lane<'d, KeyTag<ID>>) -> Option<&Slot<'d, ID>> {
        self.index.values().get(lane.slot().index().into_usize())
    }

    pub(crate) fn connection(&self, token: conn::Id<'d, KeyTag<ID>>) -> Option<&Slot<'d, ID>> {
        self.slot(token.lane())
            .filter(|slot| slot.current(token).is_some())
    }

    pub(crate) fn abort<const FINAL: bool>(
        &self,
        conn: conn::Id<'d, KeyTag<ID>>,
        epoch: Generation,
        cause: &crate::Error,
    ) {
        let Some(entry) = Entry::lookup(self, conn.index().into_usize()) else {
            return;
        };
        let slot = entry.slot();
        match (FINAL, slot.access(conn)) {
            (true, Some(State::Finalizing(current)))
            | (false, Some(State::Reserved(current) | State::Held(current)))
                if current == epoch => {}
            _ => return,
        }
        slot.start_close(cause, Disposition::Reconnect);
        entry.remove_tx::<FINAL>(conn, epoch);
        // SAFETY: the matching generation retains this initialized binding through close.
        let target = unsafe { (&*slot.bound.as_ptr()).assume_init_ref().ready };
        target.wake();
    }

    pub(crate) fn wake(&self, id: conn::Id<'d, KeyTag<ID>>) {
        if let Some(bound) = self.slot(id.lane()).and_then(|slot| slot.current(id)) {
            bound.ready.wake();
        }
    }

    pub(in crate::port) fn close_error(
        &self,
        id: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<crate::Error> {
        let slot = self.connection(id)?;
        let Some(Lifecycle::Closing { .. }) = slot.phase.get() else {
            return None;
        };
        // SAFETY: the same live slot is Closing for this exact connection.
        Some(Slot::failure(unsafe { depot::raw::Proof::new(slot) }))
    }
}

impl<'d, const ID: u8, P: ready::Policy> Entry<'_, 'd, ID, P> {
    pub(in crate::port) fn close(
        self,
        id: conn::Id<'d, KeyTag<ID>>,
        cause: &mut crate::Error,
        fate: Disposition,
    ) -> Option<Target<'d>> {
        let slot = self.slot();
        let bound = slot.current(id)?;
        let access = match slot.phase.get()? {
            Lifecycle::Closing { disposition: prior } => {
                if fate == Disposition::Permanent {
                    // SAFETY: this arm retains the same initialized Closing failure.
                    *cause = Slot::failure(unsafe { depot::raw::Proof::new(slot) });
                    if prior == Disposition::Reconnect {
                        slot.phase
                            .set(Some(Lifecycle::Closing { disposition: fate }));
                    }
                }
                return Some(bound.ready);
            }
            Lifecycle::Handshaking => None,
            Lifecycle::Ready { access, .. } => Some(slot.access_value(access)),
        };
        slot.start_close(cause, fate);
        match access {
            Some(access) => self.remove_ready(id, access),
            None => self.core.wake_ready(),
        }
        Some(bound.ready)
    }
}

const _: () = {
    assert!(size_of::<Option<Sync>>() == size_of::<Sync>());
    assert!(size_of::<Slot<'static, 0>>() <= 16 * size_of::<usize>());
    assert!(size_of::<Permit<'static, 'static, 0>>() <= 7 * size_of::<usize>());
    assert!(size_of::<Ready<'static, 'static, 0>>() == size_of::<&()>());
};

pub trait Candidate<'p, 'd: 'p, const ID: u8, P: ready::Policy>: Sized {
    type State;
    fn ready(&self) -> &Ready<'p, 'd, ID, Self::State>;
    fn remaining<I: Instance<Policy = P>>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> impl Iterator<Item = Self>;
    fn publish<I: Instance<Policy = P>>(self, port: &Port<'d, I, ID>, depth: order::Depth);
}

pub trait Route<'d, const ID: u8>: Sealed + Copy {
    type Selected<'p, P: ready::Policy + 'p>: Candidate<'p, 'd, ID, P>
    where
        'd: 'p;
    type Pinned: Route<'d, ID> + lease::Target<'d, ID>;
    const POOLED: bool;
    fn select<'p, I: Instance>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>>;
    fn pin(self, selected: conn::Id<'d, KeyTag<ID>>) -> Self::Pinned;
}

impl<'a, 'd, const ID: u8> Permit<'a, 'd, ID> {
    pub(in crate::port) fn commit<P: ready::Policy>(
        self,
        core: &Shared<'d, ID, P>,
    ) -> Ready<'a, 'd, ID> {
        self.ready.commit_sync(core, self.change, self.current);
        self.ready
    }
}

impl<'a, 'd, const ID: u8> Ready<'a, 'd, ID> {
    pub(in crate::port) fn try_new<P: ready::Policy>(
        core: &'a Shared<'d, ID, P>,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Result<Self, crate::Error> {
        let slot = core.slot(token.lane()).ok_or(crate::Error::Closed)?;
        match slot.access(token) {
            Some(State::Draining) | None => Err(crate::Error::Closed),
            Some(_) => Ok(Ready {
                slot,
                proof: PhantomData,
            }),
        }
    }
}

impl<'d, const ID: u8> Slot<'d, ID> {
    pub(crate) fn access(&self, token: conn::Id<'d, KeyTag<ID>>) -> Option<State> {
        self.current(token)?;
        match self.phase.get() {
            Some(Lifecycle::Ready { access, .. }) => Some(self.access_value(access)),
            _ => None,
        }
    }
}

impl<'d, const ID: u8, P: ready::Policy> Entry<'_, 'd, ID, P> {
    pub(crate) fn set_receive(
        &mut self,
        recv: bool,
        orders: Orders<'_, 'd>,
        token: &region::Token<region::Identity<'d>>,
    ) {
        let slot = self.slot();
        use ready::raw::Order as _;
        let Some(Lifecycle::Ready {
            access,
            receiving: current,
        }) = slot.phase.get()
        else {
            return;
        };
        if current == recv {
            return;
        }
        slot.phase.set(Some(Lifecycle::Ready {
            access,
            receiving: recv,
        }));
        let entry = Self {
            core: self.core,
            index: self.index,
        };
        if recv {
            if let Some(listed) = entry.listed() {
                listed.remove(self.core);
            }
            return;
        }
        if matches!(access, Kind::Shared) {
            entry.insert(if P::Order::RANKED {
                orders.depth(token).get() + slot.barriers()
            } else {
                0
            });
        }
        self.core.wake_ready();
    }

    pub(crate) fn reindex(&mut self, depth: Depth) {
        use ready::raw::Order as _;
        match self.slot().phase.get() {
            Some(Lifecycle::Ready {
                access: Kind::Shared,
                ..
            }) => {
                if P::Order::RANKED
                    && let Some(listed) = self.listed()
                {
                    let load = depth.get() + listed.slot().barriers();
                    // SAFETY: this witness retains the exact current member and rank.
                    unsafe {
                        self.core
                            .index
                            .order
                            .insert(listed.index, Some(listed.rank), load)
                    };
                }
            }
            Some(Lifecycle::Ready {
                access: Kind::Draining,
                ..
            }) => {
                let slot = self.slot();
                if depth.get() != 0 || !slot.is_settled() {
                    return;
                }
                // SAFETY: both private callers retain this exact Ready/Draining binding.
                let id = unsafe { (&*slot.bound.as_ptr()).assume_init_ref().token };
                let entry = Self {
                    core: self.core,
                    index: self.index,
                };
                if let Some(wake) =
                    entry.close(id, &mut crate::Error::Closed, Disposition::Reconnect)
                {
                    wake.wake();
                }
            }
            _ => {}
        }
    }

    pub(crate) fn try_settle(&mut self, status: Status, depth: Depth) -> Option<Readiness> {
        use ready::raw::Order as _;
        let slot = self.slot();
        let (access, recv) = match slot.phase.get() {
            Some(Lifecycle::Ready {
                access,
                receiving: recv,
            }) => (slot.access_value(access), recv),
            Some(Lifecycle::Closing { .. }) => return Some(Readiness::Ready),
            None | Some(Lifecycle::Handshaking) => return None,
        };
        let next = slot.pending.get().get().checked_sub(1)?;
        // SAFETY: checked subtraction preserves the retained inclusive upper bound.
        slot.pending
            .set(unsafe { bounded::raw::U32::from_proven(next) });
        let epoch = match (access, status) {
            (State::Shared, _) => {
                self.reindex(depth);
                return Some(Readiness::Ready);
            }
            (State::Draining, _) => {
                self.reindex(depth);
                return Some(Readiness::Ready);
            }
            (State::Reserved(epoch), Status::Transaction) => {
                slot.set_access(Kind::Held);
                epoch
            }
            (State::Reserved(epoch) | State::Held(epoch), _) => epoch,
            (State::Finalizing(_), Status::Transaction) => {
                return Some(Readiness::Pending);
            }
            (State::Finalizing(epoch), Status::Idle) => {
                slot.set_access(Kind::Shared);
                if !recv {
                    Self {
                        core: self.core,
                        index: self.index,
                    }
                    .insert(if P::Order::RANKED {
                        depth.get() + slot.barriers()
                    } else {
                        0
                    });
                }
                epoch
            }
        };
        // SAFETY: only the retained Ready transaction branches reach this wake.
        let conn = unsafe { (&*slot.bound.as_ptr()).assume_init_ref().token };
        self.wake_tx(conn, epoch);
        Some(Readiness::Ready)
    }
}

impl<'a, 'd, const ID: u8, P: Policy> Entry<'a, 'd, ID, P> {
    fn tx_slot(self) -> store::Entry<'a, Transaction<'d, ID>, Registration<'d, ID>, 1, ()> {
        let core = self.core;
        let index = self.index.get();
        // SAFETY: this entry comes from core's ready index. Its FIFO initializes every
        // lane of the same fixed primary capacity and stays borrowed for the entry's lifetime.
        unsafe { depot::raw::Proof::new((&core.transactions.slots, index)) }.into()
    }

    pub(super) fn try_register(
        self,
        target: Transaction<'d, ID>,
        waiter: pin::Pin<&wait::Waiter<'a, 'd>>,
        context: &Context<'_, 'd>,
    ) -> Result<(), wait::Error<'d>> {
        let core = self.core;
        if !context.waker().belongs_to(core.transactions.driver) {
            return Err(wait::Error::Foreign);
        }
        let slot = self.tx_slot();
        slot.state().waiter.try_register(waiter, context)?;
        slot.state().target.set(Some(target));
        Ok(())
    }

    pub(super) fn wake_tx(self, conn: conn::Id<'d, KeyTag<ID>>, epoch: Generation) {
        let slot = self.tx_slot();
        let target = Transaction {
            conn,
            generation: epoch,
        };
        if slot.get::<0>() != Some(target) {
            slot.push::<0>(target);
        }
        self.core.wake_ready();
    }
}

impl<'d, const ID: u8, P: Policy> Shared<'d, ID, P> {
    pub(crate) fn wake_all(&self) {
        self.signals.ready.notify();
        self.transactions.wake_all();
        self.notifications.waiters.notify();
        self.signals.egress.notify();
        self.signals.frames.notify();
    }
}

impl<'d, const ID: u8, P: ready::Policy> Shared<'d, ID, P> {
    pub(crate) fn held(&self, id: Transaction<'d, ID>) -> Option<Entry<'_, 'd, ID, P>> {
        let entry = Entry::lookup(self, id.conn.index().into_usize())?;
        (entry.slot().access(id.conn) == Some(State::Held(id.generation))).then_some(entry)
    }

    pub(crate) fn poll_settled<'target>(
        &'target self,
        target: Transaction<'d, ID>,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        ctx: &Context<'_, 'd>,
    ) -> Poll<Result<Settlement, wait::Error<'d>>> {
        if let Some(entry) = Entry::lookup(self, target.conn.index().into_usize()) {
            match entry.slot().access(target.conn) {
                Some(
                    State::Reserved(current) | State::Held(current) | State::Finalizing(current),
                ) if current == target.generation => {
                    entry.try_register(target, waiter, ctx)?;
                    return Poll::Pending;
                }
                Some(_) => return Poll::Ready(Ok(Settlement::Reusable)),
                None => {}
            }
        }
        Poll::Ready(Ok(Settlement::Lost))
    }
}

pub(crate) struct Key([u8; 8]);

impl Drop for Key {
    fn drop(&mut self) {
        self.0[4..].zeroize();
    }
}

impl Key {
    pub(crate) fn try_install<'d, const ID: u8, P: ready::Policy>(
        core: &Shared<'d, ID, P>,
        token: conn::Id<'d, KeyTag<ID>>,
        data: protocol::Wire<'_>,
    ) -> Result<(), protocol::Reason> {
        let Ok(bytes) = <&[u8; 8]>::try_from(data.as_slice()) else {
            return Err(protocol::Reason::BackendKeyWidth {
                actual: data.length(),
            });
        };
        let Some(slot) = core
            .connection(token)
            .filter(|slot| matches!(slot.phase.get(), Some(Lifecycle::Handshaking)))
        else {
            return Err(protocol::Reason::BackendKeyStale);
        };
        // SAFETY: key access is synchronous on this worker and no borrow escapes.
        unsafe { &mut *slot.key.get() }
            .vacant()
            .ok_or(protocol::Reason::DuplicateBackendKey)?
            .insert(Key(*bytes));
        Ok(())
    }

    pub(crate) fn cancel<'a, 'd, const ID: u8, P: ready::Policy>(
        core: &'a Shared<'d, ID, P>,
        target: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<(keys::Bound<'a, 'd, ID>, i32)> {
        let slot = core
            .connection(target)
            .filter(|slot| matches!(slot.phase.get(), Some(Lifecycle::Ready { .. })))?;
        // SAFETY: only the copied PID leaves this synchronous lookup.
        let key = unsafe { &*slot.key.get() }.get()?;
        let [a, b, c, d, ..] = key.0;
        Some((
            keys::Bound { slot, target },
            i32::from_be_bytes([a, b, c, d]),
        ))
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy + 'p> Candidate<'p, 'd, ID, P>
    for Listed<'p, 'd, ID, P>
{
    type State = Sequence;
    fn ready(&self) -> &Ready<'p, 'd, ID, Sequence> {
        &self.ready
    }

    fn remaining<I: Instance<Policy = P>>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> impl Iterator<Item = Self> {
        use ready::raw::Order as _;
        let core = &port.shared;
        // SAFETY: this consuming first rejection retains the same original membership and rank.
        let (next, end) = unsafe { core.index.order.remaining(self.index, self.rank) };
        Remaining { core, next, end }
    }

    fn publish<I: Instance<Policy = P>>(self, port: &Port<'d, I, ID>, depth: order::Depth) {
        use ready::raw::Order as _;
        let Listed { ready, index, rank } = self;
        if P::Order::RANKED {
            let load = depth.get() + ready.slot.barriers();
            unsafe { port.shared.index.order.insert(index, Some(rank), load) };
        }
        ready.wake();
    }
}

impl<'p, 'd: 'p, const ID: u8, P: ready::Policy> Candidate<'p, 'd, ID, P>
    for Ready<'p, 'd, ID, Generation>
{
    type State = Generation;
    fn ready(&self) -> &Self {
        self
    }
    fn remaining<I: Instance<Policy = P>>(
        self,
        _: &'p Port<'d, I, ID>,
    ) -> impl Iterator<Item = Self> {
        iter::empty()
    }
    fn publish<I: Instance<Policy = P>>(self, _: &Port<'d, I, ID>, _: order::Depth) {
        self.wake();
    }
}

impl<'d, const ID: u8> Route<'d, ID> for api::Pooled {
    type Selected<'p, P: ready::Policy + 'p>
        = Listed<'p, 'd, ID, P>
    where
        'd: 'p;
    type Pinned = conn::Id<'d, KeyTag<ID>>;
    const POOLED: bool = true;
    fn select<'p, I: Instance>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>> {
        Ok(port.shared.pick())
    }
    fn pin(self, selected: Self::Pinned) -> Self::Pinned {
        selected
    }
}

impl<'d, const ID: u8> Route<'d, ID> for conn::Id<'d, KeyTag<ID>> {
    type Selected<'p, P: ready::Policy + 'p>
        = Listed<'p, 'd, ID, P>
    where
        'd: 'p;
    type Pinned = Self;
    const POOLED: bool = false;
    fn select<'p, I: Instance>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>> {
        let core = &port.shared;
        use ready::raw::Order as _;
        let error = api::Target::new(self);
        let entry = Entry::lookup(core, self.index().into_usize()).ok_or(error)?;
        let slot = entry.slot();
        let (bound, phase) = slot.snapshot().ok_or(error)?;
        if bound.token != self {
            return Err(error);
        }
        match phase {
            Lifecycle::Ready {
                access: Kind::Shared,
                receiving: recv,
            } => {
                if recv {
                    return Ok(None);
                }
                let Some(rank) = (unsafe { core.index.order.rank(entry.index) }) else {
                    return Ok(None);
                };
                Ok(Some(Listed {
                    ready: Ready {
                        slot,
                        proof: PhantomData,
                    },
                    index: entry.index,
                    rank,
                }))
            }
            _ => Err(error),
        }
    }
    fn pin(self, _: Self) -> Self {
        self
    }
}

impl<'d, const ID: u8> Route<'d, ID> for Transaction<'d, ID> {
    type Selected<'p, P: ready::Policy + 'p>
        = Ready<'p, 'd, ID, Generation>
    where
        'd: 'p;
    type Pinned = Self;
    const POOLED: bool = false;
    fn select<'p, I: Instance>(
        self,
        port: &'p Port<'d, I, ID>,
    ) -> Result<Option<Self::Selected<'p, I::Policy>>, api::Target<'d, ID>> {
        let core = &port.shared;
        let error = api::Target::from(self);
        let entry = Entry::lookup(core, self.conn.index().into_usize()).ok_or(error)?;
        let slot = entry.slot();
        let (bound, phase) = slot.snapshot().ok_or(error)?;
        if bound.token != self.conn {
            return Err(error);
        }
        match phase {
            Lifecycle::Ready {
                access: Kind::Held,
                receiving: recv,
            } => {
                let current = unsafe { (*slot.value.get()).generation };
                if current != self.generation {
                    return Err(error);
                }
                if recv {
                    return Ok(None);
                }
                Ok(Some(Ready {
                    slot,
                    proof: PhantomData,
                }))
            }
            _ => Err(error),
        }
    }
    fn pin(self, _: conn::Id<'d, KeyTag<ID>>) -> Self {
        self
    }
}
struct Table<'d, const ID: u8> {
    slots: store::Store<Transaction<'d, ID>, Registration<'d, ID>, 1, ()>,
    driver: driver::Reference<'d>,
}

#[derive(Default)]
struct Registration<'d, const ID: u8> {
    target: cell::Cell<Option<Transaction<'d, ID>>>,
    waiter: wait::Slot<'d>,
}

impl<'d, const ID: u8> Table<'d, ID> {
    pub(super) fn try_new(
        driver: driver::Reference<'d>,
        slots: Capacity,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: store::Store::try_new(slots.entries().get())?,
            driver,
        })
    }

    pub(super) fn wake_all(&self) {
        for slot in self.slots.iter() {
            if let Some(target) = slot.state().target.get()
                && slot.get::<0>() != Some(target)
            {
                slot.push::<0>(target);
            }
        }
    }

    pub(super) fn flush(&self, work: app::Work<'_, 'd>) {
        let Some((slot, target)) = self.slots.queue::<0>().next() else {
            return;
        };
        let state = slot.state();
        if state.target.get() != Some(target) {
            return;
        }
        match state.waiter.wake_one(work) {
            wait::WakeStatus::Complete => state.target.set(None),
            wait::WakeStatus::Pending => slot.push::<0>(target),
        }
    }

    pub(super) fn is_pending(&self) -> bool {
        !self.slots.queue::<0>().is_empty()
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Step {
    Retire,
    Ready,
    Transaction,
    Notification,
    Admission,
    Frame,
}

impl Step {
    pub(super) fn next(self) -> Self {
        match self {
            Self::Retire => Self::Ready,
            Self::Ready => Self::Transaction,
            Self::Transaction => Self::Notification,
            Self::Notification => Self::Admission,
            Self::Admission => Self::Frame,
            Self::Frame => Self::Retire,
        }
    }
}

type Orders<'a, 'd> = reply::Lane<
    'a,
    'd,
    replies::Row<'d>,
    usage::Counted,
    replies::ReplyFailure<'d>,
    replies::Tag<'d>,
>;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Sequence(u64);

impl Sequence {
    pub(crate) const INITIAL: Self = Self(0);

    const fn next(self) -> Option<Generation> {
        match num::NonZero::<u64>::new(self.0.wrapping_add(1)) {
            Some(next) => Some(Generation(next)),
            None => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Generation(num::NonZero<u64>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Transaction<'d, const ID: u8> {
    pub(crate) conn: conn::Id<'d, KeyTag<ID>>,
    pub(crate) generation: Generation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct Finalizing<'d, const ID: u8>(pub(crate) Transaction<'d, ID>);

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum Kind {
    Shared,
    Reserved,
    Held,
    Finalizing,
    Draining,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum State {
    Shared,
    Reserved(Generation),
    Held(Generation),
    Finalizing(Generation),
    Draining,
}

const _: () = {
    assert!(size_of::<Sequence>() == size_of::<u64>());
    assert!(size_of::<Generation>() == size_of::<u64>());
    assert!(size_of::<Option<Transaction<'static, 0>>>() == size_of::<Transaction<'static, 0>>());
};

pub(crate) enum Settlement {
    Reusable,
    Lost,
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum Status {
    Idle,
    Transaction,
}

pub(crate) enum Readiness {
    Ready,
    Pending,
}

const _: () = assert!(size_of::<Status>() == size_of::<bool>());
const _: () = assert!(align_of::<Status>() == align_of::<bool>());

enum Failure<'d, const ID: u8> {
    Driver(crate::Error),
    Open(crate::reply::Open<'d, ID>),
    Server(server::Diagnostic<'d>),
}

pub(crate) struct Signals<'d, const ID: u8> {
    cause: cell::Cell<Option<Failure<'d, ID>>>,
    pub(crate) egress: wait::Notifier<'d>,
    pub(crate) ready: wait::Notifier<'d>,
    pub(crate) frames: wait::Notifier<'d>,
}

impl<'d, const ID: u8> Signals<'d, ID> {
    pub(crate) fn is_failed(&self) -> bool {
        // SAFETY: this observation neither mutates the cell nor calls user code.
        unsafe { &*self.cause.as_ptr() }.is_some()
    }

    pub(crate) fn failure(&self) -> Option<crate::reply::Error<'d, ID>> {
        // SAFETY: copying errors and retaining the local diagnostic neither mutate
        // this cell nor call user code. No borrowed cause escapes this match.
        match unsafe { &*self.cause.as_ptr() } {
            Some(Failure::Driver(error)) => Some(crate::reply::Error::Driver(*error)),
            Some(Failure::Open(cause)) => Some(crate::reply::Error::Open(*cause)),
            Some(Failure::Server(error)) => Some(match error.try_clone() {
                Ok(error) => crate::reply::Error::Server(error),
                Err(error) => crate::reply::Error::Driver(crate::Error::ResponseRetain(error)),
            }),
            None => None,
        }
    }

    pub(crate) fn clear_open(&self) {
        // SAFETY: this observation ends before replacement and calls no user code.
        let clear = matches!(unsafe { &*self.cause.as_ptr() }, Some(Failure::Open(_)));
        if clear {
            forget(self.cause.replace(None));
        }
    }

    pub(crate) fn record_fatal(&self, error: crate::Error) {
        self.record_cause(Failure::Driver(error));
    }

    pub(crate) fn record_reply(&self, error: server::Diagnostic<'d>) {
        self.record_cause(Failure::Server(error));
    }

    fn record_cause(&self, failure: Failure<'d, ID>) {
        // SAFETY: this observation ends before replacement or diagnostic destruction.
        let replace = matches!(
            unsafe { &*self.cause.as_ptr() },
            None | Some(Failure::Open(_))
        );
        if replace {
            forget(self.cause.replace(Some(failure)));
        }
    }

    pub(crate) fn exhaust(&self, key: attempt::Id<'d, route::KeyTag<ID>>, cause: open::Exhaustion) {
        self.record_cause(Failure::Open(crate::reply::Open::Exhaustion { key, cause }));
    }

    pub(crate) fn failed(
        &self,
        key: attempt::Id<'d, route::KeyTag<ID>>,
        cause: attempt::ConnectFault,
    ) {
        self.record_cause(Failure::Open(crate::reply::Open::Transport { key, cause }));
    }
}

pub struct Node<
    I: Instance,
    const ID: u8 = 0,
    E: env::Spec = env::Bundle<Tcp, Identity, Throughput>,
> {
    pub settings: Plan<I, ID>,
    pub set: Snapshot<E>,
    pub plan: plan::Plan<KeyTag<ID>, { CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
}

impl<I: Instance, const ID: u8, E: env::Spec> settings::Resource for Node<I, ID, E> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.plan.include_in(needs)
    }
}

impl<I, const ID: u8, E> provider::Setup for Node<I, ID, E>
where
    I: Instance,
    E: env::Spec<Wire = Identity>,
    <E::Transport as net::Transport>::Addr: Eq,
{
    type Error = Build;
    type NativeError = creation::Error;
    type Profile = E::Driver;
    type Pending<'d>
        = Prepared<ID, E>
    where
        Self: 'd;
    type Storage<'d>
        = ()
    where
        Self: 'd;
    type Port<'storage, 'd>
        = Port<'d, I, ID>
    where
        Self: 'd,
        'd: 'storage;

    fn prepare<'storage, 'd: 'storage>(
        self,
        _: &'storage mut (),
        driver: &mut driver::Local<'d>,
    ) -> Result<(Self::Port<'storage, 'd>, Self::Pending<'d>), Self::Error>
    where
        Self: 'd,
    {
        let Self {
            settings,
            set,
            plan,
        } = self;
        let (port, protocol, ingress) = settings.prepare(driver)?;
        Ok((
            port,
            Prepared {
                protocol,
                ingress,
                plan,
                set,
            },
        ))
    }
}

pub struct Prepared<const ID: u8, E: env::Spec> {
    protocol: protocol::Codec,
    ingress: ingress::Plan<ingress::Local>,
    plan: plan::Plan<KeyTag<ID>, { CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
    set: Snapshot<E>,
}

pub struct Plan<I: Instance, const ID: u8 = 0> {
    database: crate::Config,
    config: config::Config<I::Policy>,
}

impl<I: Instance, const ID: u8> Plan<I, ID> {
    pub fn config(&self) -> &config::Config<I::Policy> {
        &self.config
    }

    pub fn assemble<E>(
        self,
        set: Snapshot<E>,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<Node<I, ID, E>, health::Error>
    where
        E: env::Spec<Wire = Identity>,
    {
        let plan =
            plan::Layout::from_side(self.config.side()).into_plan(plan::Spec::new(base, max)?);
        Ok(Node {
            settings: self,
            set,
            plan,
        })
    }

    pub fn prepare<'d>(
        self,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        (
            Port<'d, I, ID>,
            protocol::Codec,
            ingress::Plan<ingress::Local>,
        ),
        Build,
    > {
        let Self { database, config } = self;
        let layouts = config.layouts();
        let cap = config.side().primary();
        let shared = Shared::try_new(
            database,
            &config,
            driver.driver_ref(),
            driver.region_token().proof(),
        )
        .map_err(Build::Runtime)?;
        let frames = pool::Pool::try_from(layouts.requests.frames).map_err(Build::Requests)?;
        let controls = pool::Pool::try_from(layouts.requests.controls).map_err(Build::Requests)?;
        let cancel = registry::Registry::try_new(cap).map_err(Build::Cancel)?;
        let buffer = Storage::try_new(cap).map_err(Build::CancelBuffer)?;
        let queue = queue::Arena::try_new(layouts.requests.queue, driver.region_token())
            .map_err(Build::Queue)?;
        let deadline = deadline::Source::new(driver.driver_ref().timer(), config.operation_window);
        let proof = driver.region_token().proof();
        let memory = config.memory_bound().ingress;
        let ingress =
            ingress::Plan::local(ingress::Bytes::from_limit(memory.retained), memory.owners);
        let protocol = protocol::Codec::new(&config);
        let storage =
            reply::Storage::try_new(layouts.response_arena, proof).map_err(Build::Replies)?;
        let reports = match layouts.groups {
            Some(layout) => Some(groups::Access::try_new(
                layout,
                driver.state_token().proof(),
            )?),
            None => None,
        };
        let replies = storage
            .try_arena::<replies::ReplyFailure<'d>, replies::Tag<'d>>()
            .map_err(Build::Replies)?;
        let queue = queue
            .try_bind(replies.capacity())
            .map_err(Build::QueueDomain)?;
        let port = Port {
            shared,
            lifecycle: Cancel { cancel, buffer },
            deadline,
            inflight_limit: layouts.inflight,
            retention_headroom: layouts.retention_headroom,
            requests: requests::Storage {
                queue,
                frames,
                controls,
            },
            responses: replies,
            diagnostics: reports,
        };
        Ok((port, protocol, ingress))
    }
}

#[repr(transparent)]
#[doc(hidden)]
pub struct Payload(pool::Span<owners::Plain<pool::Width<16>>, pool::Owned, state::Uninit>);

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

impl Residency for Payload {
    fn resident(&self) -> usize {
        self.0.capacity().get() as usize
    }
}

// SAFETY: The exclusive lease retains one immutable, fully initialized 16-byte
// prefix until Drop clears it immediately before returning the pool slot.
unsafe impl<'d> data::raw::Contiguous<'d> for Payload {}

// SAFETY: the lease retains the pool allocation and the exclusive physical slot
// across owner moves. Only destruction clears and returns that exact slot.
unsafe impl<'d> data::raw::StableOwner<'d> for Payload {}

impl Drop for Payload {
    fn drop(&mut self) {
        self.0.as_mut_slice().zeroize();
    }
}

const _: () = assert!(size_of::<Payload>() == 2 * size_of::<usize>());

pub(crate) struct Storage {
    pool: pool::Pool<state::Uninit, owners::Plain<pool::Width<16>>>,
    slots: NonZero<usize>,
}

impl Storage {
    pub(in crate::port) fn try_new(capacity: Capacity) -> Result<Self, pool::CreateError> {
        let slots = capacity.nonzero();
        let layout = pool::Width::new(slots.get()).map_err(pool::CreateError::Layout)?;
        let pool = pool::Pool::try_from(layout).map_err(pool::CreateError::Exhausted)?;
        Ok(Self { pool, slots })
    }

    pub(in crate::port) const fn capacity(&self) -> NonZero<usize> {
        self.slots
    }

    pub(in crate::port) fn acquire(&self, key: &[u8; 8]) -> Option<Payload> {
        const HEADER: [u8; 8] = ((16u64 << 32) | Fe::CANCEL_REQUEST as u64).to_be_bytes();
        Some(Payload(self.pool.copy([&HEADER, key])?))
    }
}
