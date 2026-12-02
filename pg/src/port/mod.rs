use std::num;

use cartel_core::{deadline, queue, reply};
use dope::{
    core::client,
    core::driver::{route::KeyTag, schedule::app::Work},
    manifold::{
        client::{app, close, conn, side::registry},
        network::connection::egress,
    },
};
use o3::{
    alloc,
    base::cell::region,
    buffer::pool::{CreateError, Pool},
};
use reply::{layout, order};

use crate::{api, port::replies::groups, schema};

mod backend;
pub mod config;
mod node;
mod plan;
pub(crate) mod runtime;
pub(crate) use runtime::ready::pool;
pub mod ready;
pub mod replies;
#[doc(hidden)]
pub mod requests;

#[doc(hidden)]
pub use backend::Payload;
pub(crate) use backend::Storage;
pub use node::{Host, Node, Prepared};
pub use plan::Plan;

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

pub(super) struct Lifecycle<'d, const ID: u8> {
    pub(super) cancel: registry::Registry<'d, Payload, KeyTag<ID>>,
    pub(super) buffer: backend::Storage,
}

pub struct Port<'d, I: Instance, const ID: u8 = 0> {
    pub(super) shared: runtime::Shared<'d, ID, I::Policy>,
    pub(super) lifecycle: Lifecycle<'d, ID>,
    pub(super) deadline: deadline::Source<'d>,
    pub(super) retention_headroom: usize,
    inflight_limit: layout::Entries,
    request_queue: queue::Arena<'d, requests::Frame<'d>>,
    pub(crate) requests: Pool,
    controls: Pool,
    responses: reply::Arena<
        'd,
        replies::Row<'d>,
        cartel_core::reply::usage::Counted,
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
        config: config::Configuration<P>,
    ) -> Plan<(Q, P), ID> {
        Plan { database, config }
    }
}

impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
    pub(crate) fn poll_frame<'target>(
        &'target self,
        cx: &dope::core::executor::task::Context<'_, 'd>,
        waiter: std::pin::Pin<&dope::core::executor::task::wait::Waiter<'target, 'd>>,
    ) -> std::task::Poll<Result<o3::buffer::pool::Span, crate::reply::Error<'d, ID>>> {
        self.shared.failure().map_or(Ok(()), Err)?;
        if let Some(frame) = self.requests.acquire() {
            waiter.unregister();
            return std::task::Poll::Ready(Ok(frame));
        }
        self.shared
            .frame_waiters
            .try_register(waiter, cx)
            .map_err(crate::reply::Error::Wait)?;
        std::task::Poll::Pending
    }

    pub fn cancellations(&self) -> &registry::Registry<'d, Payload, KeyTag<ID>> {
        &self.lifecycle.cancel
    }

    pub(super) fn backpressure(&self, held: num::NonZero<usize>) -> crate::Error {
        crate::Error::Backpressure {
            inflight: self.responses.inflight(),
            transactions: held,
            cap: self.inflight_limit,
        }
    }

    pub(crate) fn activate(&self, entry: &conn::Activation<'_, 'd, KeyTag<ID>>) -> app::Admission {
        let ready = entry.ready();
        if self
            .shared
            .slot(entry.lane())
            .is_some_and(|slot| slot.bind(entry.connection(), ready))
        {
            self.lane(entry.lane()).bind_retire(ready);
            app::Admission::Attached
        } else {
            let reason = close::Directive::cut_final(crate::error::resource_failure());
            self.shared.reject(reason.reason());
            app::Admission::Rejected(reason)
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
            && slot.settled()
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

mod raw {
    use o3::depot;

    use super::{
        Instance, KeyTag, Port, Work, conn, egress, order, queue, region, replies, reply, requests,
    };

    impl<'d, I: Instance, const ID: u8> Port<'d, I, ID> {
        pub(crate) fn lane(&self, lane: conn::Lane<'d, KeyTag<ID>>) -> replies::Orders<'_, 'd> {
            let index = reply::LaneIndex::from_conn(lane);
            // SAFETY: this Port admitted and privately retains both physical lane extents.
            reply::Arena::lane(unsafe { depot::raw::Proof::new((&self.responses, index)) })
        }

        pub(super) fn queue_lane(
            &self,
            index: reply::LaneIndex,
        ) -> queue::Lane<'_, 'd, requests::Frame<'d>> {
            // SAFETY: private callers use a lane admitted by this Port's response or connection owner.
            queue::Arena::from_source(unsafe {
                depot::raw::Proof::new((&self.request_queue, index))
            })
        }

        pub(crate) fn retire_replies(
            &self,
            token: conn::Id<'d, KeyTag<ID>>,
            work: Work<'_, 'd>,
            region: &mut region::Token<region::Identity<'d>>,
        ) -> egress::Cleared {
            let Some(cause) = self.shared.closing_failure(token) else {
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
                            replies::groups::Access::release_tag(tag, lane);
                        }
                        if let Some(retired) = retired {
                            // SAFETY: this retirement came from the same original lane and is consumed once.
                            unsafe { lane.defer_retire(retired) };
                        }
                    }
                    reply::raw::End::Open => {
                        // SAFETY: closing_failure converts to a zero-resource Failed(crate::Error).
                        unsafe { end.fail_zero(&cause) };
                        entry.cancel_entry();
                        let (_, tag) = entry.take();
                        if let Some(tag) = tag {
                            replies::groups::Access::release_tag(tag, lane);
                        }
                        signal.notify();
                    }
                    reply::raw::End::Complete
                    | reply::raw::End::Failed(_)
                    | reply::raw::End::Draining
                    | reply::raw::End::DrainingFailed(_) => {
                        let (_, tag) = entry.take();
                        if let Some(tag) = tag {
                            replies::groups::Access::release_tag(tag, lane);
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
                        replies::groups::Access::release_tag(tag, lane);
                    }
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

use dope::{
    manifold::{app::env, service},
    net,
};
