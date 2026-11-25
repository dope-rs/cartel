use cartel_core::reply::{order::Front, usage};
use dope::{
    core::driver::route::KeyTag,
    manifold::client::session::{response, response::work},
};

use crate::{
    port::{self, CONNECTOR_CONNECTION_LIMIT, Instance, replies},
    protocol::{
        Reason,
        logic::{Context, Owner, Session, drain},
        runtime::{ready, tx::poll},
    },
    reply::server::Diagnostic,
};

/// Linear response continuation moved into the connector connection slot.
#[doc(hidden)]
pub struct Pending<'d>(Kind<'d>);

enum Kind<'d> {
    Reply(Result<replies::Row<'d>, Diagnostic<'d>>),
    Ready(poll::Status),
}

impl<'d> Pending<'d> {
    pub(super) const fn reply(reply: Result<replies::Row<'d>, Diagnostic<'d>>) -> Self {
        Self(Kind::Reply(reply))
    }

    pub(super) const fn ready(status: poll::Status) -> Self {
        Self(Kind::Ready(status))
    }

    fn retry<'life, I: Instance, const ID: u8>(
        port: &'life port::Port<'d, I, ID>,
        ctx: &mut Context<'_, 'd, I, ID>,
        reply: Result<replies::Row<'d>, Diagnostic<'d>>,
    ) -> response::Settlement<Self> {
        let Some(entry) = ctx.state.entry() else {
            port.fail(ctx, crate::Error::Protocol(Reason::RowUnknown));
            return response::Settlement::Ready;
        };
        // SAFETY: this continuation and connection state belong to the same native Port.
        let entry = ready::Entry::from_source(unsafe {
            o3::depot::raw::Proof::new((&port.shared, entry))
        });
        let mut queue = replies::Lane::new(port, ctx.conn_id, entry, ctx.region());
        let lane = queue.lane;
        let selected = queue.ordered();
        match reply {
            Ok(row) => match selected.try_push(row) {
                Ok(())
                | Err(usage::InsertError::Front {
                    front: Front::Detached,
                    ..
                }) => {}
                Err(usage::InsertError::Backpressure { value, .. }) => {
                    return response::Settlement::Blocked(Self::reply(Ok(value)));
                }
                Err(usage::InsertError::Capacity { cause, .. }) => {
                    port.fail(ctx, crate::Error::ReplyCapacity(cause));
                }
                Err(usage::InsertError::Front { front, .. }) => {
                    port.fail(ctx, crate::Error::ReplyFront(front));
                }
            },
            Err(diagnostic) => match selected.try_failure() {
                Ok(slot) => match Self::try_publish(entry, lane, slot, diagnostic) {
                    Ok(Some(pending)) => return response::Settlement::Blocked(pending),
                    Ok(None) => {}
                    Err(error) => port.fail(ctx, error),
                },
                Err(Front::Detached) => queue.complete(),
                Err(front) => port.fail(ctx, crate::Error::ReplyFront(front)),
            },
        }
        response::Settlement::Ready
    }
}

impl<'life, 'd: 'life, I: Instance, const ID: u8>
    response::Action<
        'life,
        'd,
        port::Port<'d, I, ID>,
        Session,
        KeyTag<ID>,
        CONNECTOR_CONNECTION_LIMIT,
    > for Pending<'d>
{
    fn settle<A: work::Admission>(
        item: response::Item<Self>,
        owner: &mut Owner<'life, 'd, I, ID>,
        work: &mut A,
        ctx: &mut Context<'_, 'd, I, ID>,
    ) -> response::Settlement<Self> {
        let port = owner.root();
        match item.into_inner().0 {
            Kind::Ready(status) => match drain::try_settle(port, ctx, status, work) {
                Ok(true) => response::Settlement::Ready,
                Ok(false) => {
                    response::Settlement::Yield(Self::ready(status))
                }
                Err(error) => {
                    port.fail(ctx, error);
                    response::Settlement::Ready
                }
            },
            Kind::Reply(reply) => match work.admit() {
                true => Self::retry(port, ctx, reply),
                false => response::Settlement::Yield(Self::reply(reply)),
            },
        }
    }
}

mod raw {
    use cartel_core::reply::Failure;

    use super::{Diagnostic, Pending, ready, replies, usage};

    impl<'d> Pending<'d> {
        pub(in crate::protocol::logic) fn try_publish<'port, P: ready::Policy, const ID: u8>(
            mut entry: ready::Entry<'_, 'd, ID, P>,
            lane: replies::Orders<'port, 'd>,
            slot: Failure<'_, 'port, 'd, replies::ReplyFailure<'d>, replies::Tag<'d>>,
            diagnostic: Diagnostic<'d>,
        ) -> Result<Option<Self>, crate::Error> {
            let amount = usage::Footprint::footprint(&diagnostic);
            // SAFETY: this Open entry retains the original lane. Server uses
            // the exact same diagnostic footprint as this admission.
            let (lease, order, end, signal) = match unsafe { slot.try_reserve(amount) } {
                Ok(admitted) => admitted,
                Err(usage::Acquire::Backpressure(_)) => {
                    return Ok(Some(Self::reply(Err(diagnostic))));
                }
                Err(usage::Acquire::Capacity(cause)) => {
                    return Err(crate::Error::ReplyCapacity(cause));
                }
            };
            // SAFETY: the value has exactly the footprint held by this lease.
            unsafe { end.fail(replies::ReplyFailure::Server(diagnostic), *lease.item()) };
            let _ = lease.into_parts();
            order.cancel_entry();
            let (depth, tag) = order.take();
            if let Some(tag) = tag {
                replies::groups::Access::release_tag(tag, lane);
            }
            signal.notify();
            entry.reindex(depth);
            Ok(None)
        }
    }
}
