use cartel_core::reply::{self, recv::{self, attach}};
use dope::{core::driver::route, manifold::client::conn::Id};
use o3::base::cell::region;

use crate::{
    Block, Error, client,
    port::{self, schedule::routes::Access},
    request::encode,
};

pub(crate) enum Reject<'d, const ID: u8> {
    Blocked {
        cause: Block,
        frame: encode::Complete,
    },
    Failed(Error<'d, ID>),
}

impl<'s, 'd, const ID: u8> port::Port<'s, 'd, ID> {
    pub(crate) fn try_pool<'app>(
        &'app self,
        region: &mut region::Token<region::Identity<'d>>,
        frame: encode::Complete,
    ) -> Result<(Id<'d, route::KeyTag<ID>>, recv::Registration<'app, 'd, crate::protocol::parser::frame::Stored<'s, 'd>, client::Failure<'d>>), Reject<'d, ID>> {
        if self.is_exhausted() {
            return Err(Reject::Failed(Error::Reply(attach::Error::IdentityExhausted)));
        }
        let mut blocked = Block::Pool;
        for _ in 0..self.routes.len() {
            let Some(conn) = self.routes.next() else {
                break;
            };
            let Some((token, Access::Shared)) = conn.access() else {
                continue;
            };
            let reps = self.lane(token);
            match reps.registration() {
                reply::Registration::Available => {}
                reply::Registration::Full => continue,
                reply::Registration::IdentityExhausted => {
                    return Err(Reject::Failed(Error::Reply(attach::Error::IdentityExhausted)));
                }
            }
            let slot = match self.request_lane(token).reserve() {
                Ok(slot) => slot,
                Err(cause) => {
                    blocked = Block::Queue(cause);
                    continue;
                }
            };
            let reply = reps
                .register(region, recv::Accepted::Payload, ())
                .map_err(|cause| Reject::Failed(Error::Reply(cause)))?;
            slot.push(region, frame.into());
            conn.unlink::<0>(token);
            conn.wake();
            return Ok((token, reply));
        }
        let cause = if self.routes.is_active() {
            blocked
        } else {
            Block::Inactive
        };
        Err(Reject::Blocked { cause, frame })
    }

    pub(crate) fn try_dispatch_lease<'app>(
        &'app self,
        region: &mut region::Token<region::Identity<'d>>,
        frame: encode::Complete,
        token: Id<'d, route::KeyTag<ID>>,
    ) -> Result<(Id<'d, route::KeyTag<ID>>, recv::Registration<'app, 'd, crate::protocol::parser::frame::Stored<'s, 'd>, client::Failure<'d>>), Reject<'d, ID>> {
        let Some(conn) = self.routes.exclusive(token) else {
            return Err(Reject::Failed(Error::Unavailable));
        };
        let reps = self.lane(conn.connection());
        let slot = match self.request_lane(conn.connection()).reserve() {
            Ok(slot) => slot,
            Err(cause) => return Err(Reject::Blocked { cause: Block::Queue(cause), frame }),
        };
        let reply = reps
            .register(region, recv::Accepted::Payload, ())
            .map_err(|cause| Reject::Failed(Error::Reply(cause)))?;
        slot.push(region, frame.into());
        conn.wake();
        Ok((token, reply))
    }
}
