use cartel_core::{
    deadline::{Elapsed, RequestPhase},
    frame::Buffer,
    queue,
    reply::{self, order, usage},
};
use dope::{
    core::driver::{route, schedule::app::Work},
    manifold::client::{
        app::request,
        close,
        conn::{Activation, Id},
        session::{self, turns},
    },
    manifold::network::connection::egress,
};
use dope_fiber::reply::{
    LaneIndex,
    order::{Cutoff, Depth},
};
pub(crate) use lease::Lease;
use o3::{base::cell::region, depot::{capacity::Physical, raw::Proof}};
pub(crate) use plan::Reject;
pub(crate) use routes::Routes;
use routes::{Access, Acquire, Bind};

use crate::{client, port, protocol::parser::frame};
use routes::slot;

mod lease;
mod plan;
mod routes;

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

enum Link {
    Unchanged,
    Added,
}

impl<'s, 'd, const ID: u8> port::Port<'s, 'd, ID> {
    pub(crate) fn activate(
        &self,
        act: &Activation<'_, 'd, route::KeyTag<ID>>,
    ) -> Result<(), close::Directive> {
        let token = act.connection();
        let ready = act.ready();
        let lane = act.lane();
        let Some(conn) = self.routes.get(lane.slot().index().into_usize()) else {
            return Err(activation_rejected());
        };
        let index = LaneIndex::from_conn(lane);
        let response = self.responses.try_lane(index).map_err(|_| activation_rejected())?;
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
        let connection = conn.connection();
        let reps = self.lane(connection);
        let lane = self.request_lane(conn.connection());
        publish(&conn, reps.depth(region), lane, region);
        self.clear_fatal(connection, region);
        self.activity.wake_all();
        Ready::Committed
    }

    pub(crate) fn responses(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Option<reply::Lane<'_, 'd, frame::Stored<'s, 'd>, client::Failure<'d>>> {
        let conn = self.routes.bound(token)?.0;
        Some(self.lane(conn.connection()))
    }

    pub(crate) fn received(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        cutoff: Cutoff,
        has_prefix: bool,
        region: &region::Token<region::Identity<'d>>,
    ) {
        let Some(conn) = self.routes.get(token.index().into_usize()) else {
            return;
        };
        conn.received(token, cutoff, has_prefix, region, self);
    }

    pub(crate) fn try_input(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        input: session::Input,
    ) -> Result<(), client::Failure<'d>> {
        if matches!(input, session::Input::Partial)
            && self
                .routes
                .bound(token)
                .is_some_and(|(_, frontier)| {
                    frontier.is_some_and(|[first, _]| first.is_empty())
                })
        {
            return Err(client::Failure::UnexpectedResponse);
        }
        Ok(())
    }

    pub(super) fn withdraw(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        err: client::Failure<'d>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Id<'d, route::KeyTag<ID>>> {
        let conn = self.routes.fail(token, err)?;
        let connection = conn.connection();
        withdraw(&conn, self.lane(connection), region);
        Some(connection)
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

    pub(crate) fn quarantine(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        reason: close::Reason,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        self.withdraw(token, client::Failure::from_close(reason), region);
    }

    pub(crate) fn clear_recv(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        ctx: &mut turns::Retirement<'_, '_, 'd>,
    ) -> egress::Cleared {
        use dope_fiber::reply::Progress;

        let (work, region) = ctx.parts();
        let Some((conn, cause)) = self.routes.failure(token) else {
            return egress::Cleared::Done;
        };
        let reps = self.lane(conn.connection());
        match reps.fail(work, region, &cause) {
            Progress::Pending(_) => egress::Cleared::Retry,
            Progress::Complete(_) => egress::Cleared::Done,
        }
    }

    pub(crate) fn clear_send(
        &self,
        token: Id<'d, route::KeyTag<ID>>,
        ctx: &mut turns::Retirement<'_, '_, 'd>,
    ) -> egress::Cleared {
        let Some((conn, _)) = self.routes.bound(token) else {
            return egress::Cleared::Done;
        };
        let reqs = self.request_lane(conn.connection());
        let (work, region) = ctx.parts();
        reqs.clear(work, region, &self.activity.dispatch)
    }
}

fn activation_rejected() -> close::Directive {
    close::Directive::cut_final(close::Reason::Local(close::LocalOrigin::ResourceFailure))
}

impl<'s, 'd, const ID: u8> port::Port<'s, 'd, ID> {
    pub(crate) fn try_lease<'app, B: ?Sized>(
        &'app self,
        redis: client::Redis<'app, 's, 'd, B, ID>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Lease<'app, 's, 'd, B, ID>> {
        refresh(self, region);
        for _ in 0..self.routes.len() {
            let conn = self.routes.pop::<0>()?;
            let token = conn.connection();
            match conn.acquire(token) {
                Acquire::Acquired => {}
                Acquire::Stale => continue,
            }
            self.lane(conn.connection()).deactivate(region);
            return Some(Lease::new(redis, conn));
        }
        None
    }

    pub(crate) fn drain(
        &self,
        reqs: &mut request::Requests<'_, '_, 'd, Buffer, route::KeyTag<ID>>,
    ) -> Result<(), client::Failure<'d>> {
        let token = reqs.connection();
        let Some((conn, _)) = self.routes.bound(token) else {
            return Ok(());
        };
        if let Some(reason) = conn.retry_reason(token) {
            reqs.close(close::Directive::cut_retry(reason));
            return Ok(());
        }
        let (_, result) = self.request_lane(conn.connection()).drain(reqs);
        result.map_err(client::Failure::RequestReserve)
    }

    pub(super) fn release(
        &self,
        conn: &slot::Bound<'_, 'd, ID>,
    ) {
        if let Release::Shared = conn.release(conn.connection()) {
            conn.schedule::<1>(conn.connection());
            self.activity.wake_all();
        }
    }
}

fn withdraw<'s, 'd, const ID: u8>(
    conn: &slot::Bound<'_, 'd, ID>,
    reps: reply::Lane<'_, 'd, frame::Stored<'s, 'd>, client::Failure<'d>>,
    region: &mut region::Token<region::Identity<'d>>,
) {
    let token = conn.connection();
    conn.unlink::<0>(token);
    conn.unlink::<1>(token);
    reps.deactivate(region);
}

fn publish<'d, const ID: u8>(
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
    state: &port::Port<'s, 'd, ID>,
    region: &mut region::Token<region::Identity<'d>>,
) {
    let mut deferred = None;
    while state.routes.front::<1>() != deferred {
        let Some(conn) = state.routes.pop::<1>() else {
            return;
        };
        let token = conn.connection();
        if !matches!(conn.access(), Some((connection, Access::Shared)) if connection == token)
        {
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

impl<'s, 'd, const ID: u8> port::Port<'s, 'd, ID> {
    fn lane(
        &self,
        connection: Id<'d, route::KeyTag<ID>>,
    ) -> reply::Lane<'_, 'd, frame::Stored<'s, 'd>, client::Failure<'d>> {
        // SAFETY: this Port's routes yield only IDs admitted by activate into these responses.
        let physical = unsafe { Proof::<_, Physical>::new((&self.responses, LaneIndex::from_conn(connection.lane()))) };
        reply::Arena::lane(physical)
    }

    fn request_lane(
        &self,
        connection: Id<'d, route::KeyTag<ID>>,
    ) -> queue::Lane<'_, 'd, Buffer, ()> {
        // SAFETY: this same Port binds this queue extent once; the ID came from its admitted routes.
        let physical = unsafe { Proof::<_, Physical>::new((&self.queue, LaneIndex::from_conn(connection.lane()))) };
        queue::Arena::from_source(physical)
    }

    fn is_exhausted(&self) -> bool {
        self.responses.is_exhausted()
    }

    pub(crate) fn maintain(
        &self,
        work: Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<reply::Released> {
        self.responses.maintain(work, token)
    }

    pub(crate) fn work(&self) -> reply::Work {
        self.responses.work()
    }
}

impl<'s, 'd, const ID: u8> port::Port<'s, 'd, ID> {
    pub(crate) fn publish_reply(
        &self,
        frame: frame::Stored<'s, 'd>,
        lane: crate::protocol::parser::storage::Lane<'s, 'd>,
        ctx: &mut turns::Context<'_, 'd, crate::protocol::ConnState, Buffer, route::KeyTag<ID>>,
    ) -> Option<client::Pending<'s, 'd>> {
        let token = ctx.conn_id;
        let Some((conn, frontier)) = self
            .routes
            .bound(token)
        else {
            self.fail_reply(client::Failure::UnexpectedResponse, ctx);
            drop(frame);
            return None;
        };
        if frontier.is_some_and(|[first, _]| first.is_empty()) {
            self.fail_reply(client::Failure::ResponseFront(order::Front::Empty), ctx);
            drop(frame);
            return None;
        }
        let reps = self.lane(conn.connection());
        let region = ctx.region();
        let selected = reps.select(region);
        // SAFETY: both frontiers were observed from this Port's same reply arena.
        let last = unsafe { selected.is_cutoff(frontier.map_or(Cutoff::EMPTY, |[_, last]| last)) };
        match selected.try_push(frame) {
            Ok(()) => {}
            Err(usage::InsertError::Front {
                value,
                front: order::Front::Detached,
            }) => drop(value),
            Err(usage::InsertError::Backpressure { value, .. }) => {
                return Some(client::Pending(value, lane));
            }
            Err(usage::InsertError::Capacity { value, cause }) => {
                self.fail_reply(client::Failure::ResponseCapacity(cause), ctx);
                drop(value);
                return None;
            }
            Err(usage::InsertError::Front { value, front }) => {
                self.fail_reply(client::Failure::ResponseFront(front), ctx);
                drop(value);
                return None;
            }
        }
        let depth = reps.complete(region);
        self.activity.wake_send();
        let shared = conn.published(token, last);
        if shared
            && matches!(
                publish(&conn, depth, self.request_lane(conn.connection()), region),
                Link::Added
            )
        {
            self.activity.wake_lease();
        }
        None
    }
}
