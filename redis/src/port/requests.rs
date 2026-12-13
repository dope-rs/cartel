use std::{num, task::Poll};

use cartel_core::{frame::Sensitivity, reply::order::Depth};
use o3::{
    alloc,
    buffer::{pool, write::measured},
};

use crate::port::{
    app::Root,
    routes::{Access, Closing, State},
};
use crate::protocol::parser::frame::Plan;
use crate::{
    Buffer, Port,
    client::{self, ops::scripts::Initial, settings},
    request::{Error, encode},
};
use dope::{
    core::driver::route,
    manifold::{
        client::{
            app::{self, request},
            close, deadline, session,
        },
        network::{conn::egress::NonEmpty, wire},
    },
};
use o3::base::cell::region;

pub struct Pools {
    pub(crate) direct: pool::Pool,
    bulk: Option<pool::Pool>,
}

impl Pools {
    pub(super) fn try_new(config: &settings::Config) -> Result<Self, alloc::Error> {
        let direct = pool::Pool::try_from(config.request_pool())?;
        let bulk = config.bulk_pool().map(pool::Pool::try_from).transpose()?;
        Ok(Self { direct, bulk })
    }

    pub(crate) fn frame(&self) -> Result<pool::Span, Error> {
        self.direct.acquire().ok_or(Error::NO_FRAME)
    }

    pub(crate) fn try_copy<const N: usize>(
        &self,
        bytes: &[u8; N],
    ) -> Result<NonEmpty<Buffer>, Error> {
        let wire = NonEmpty::fixed(bytes);
        let span = wire
            .try_copy(&self.direct)
            .or_else(|cause| wire.try_copy(self.bulk.as_ref().ok_or(cause)?))
            .map_err(Error::Capacity)?
            .ok_or(Error::NO_FRAME)?;
        Ok(span.with_return(Sensitivity::Plain.policy()))
    }

    pub(crate) fn bind_direct(
        &self,
        length: encode::Length,
    ) -> Result<pool::Limit<&pool::Pool, ()>, Error> {
        Self::limit(&self.direct, length.nonzero())
    }

    pub(crate) fn bind_bulk(
        &self,
        required: num::NonZero<usize>,
    ) -> Result<pool::Limit<&pool::Pool, ()>, Error> {
        use o3::buffer::write::consume;

        let pool = self
            .bulk
            .as_ref()
            .ok_or_else(|| Error::Capacity(consume::Error::empty(required)))?;
        Self::limit(pool, required)
    }

    pub(crate) fn bind_plan<I: measured::Source>(
        &self,
        plan: measured::Plan<I>,
    ) -> Result<measured::Bound<'_, I>, Error> {
        match plan.try_bind(&self.direct) {
            Ok(bound) => Ok(bound),
            Err((plan, cause)) => plan
                .try_bind(self.bulk.as_ref().ok_or(Error::Capacity(cause))?)
                .map_err(|refused| Error::Capacity(refused.1)),
        }
    }

    pub(crate) fn bind(
        &self,
        length: encode::Length,
    ) -> Result<pool::Limit<&pool::Pool, ()>, Error> {
        match (self.bind_direct(length), &self.bulk) {
            (Err(_), Some(pool)) => Self::limit(pool, length.nonzero()),
            (direct, _) => direct,
        }
    }

    pub(crate) fn acquire(
        &self,
        length: encode::Length,
    ) -> Result<pool::Limit<pool::Span, ()>, Error> {
        self.bind(length)?.acquire().ok_or(Error::NO_FRAME)
    }

    fn limit(
        pool: &pool::Pool,
        required: num::NonZero<usize>,
    ) -> Result<pool::Limit<&pool::Pool, ()>, Error> {
        pool::Limit::try_bind(pool, required.get(), ())
            .map_err(|((), cause)| Error::Capacity(cause))
    }
}

impl<
    'w,
    'r: 'w,
    's: 'r,
    'd: 's,
    P: 'r,
    I: Initial + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Requests<'w, 'd, W, route::KeyTag<ID>> for Plan<I, EXPECTED, COUNT, &'r P>
where
    W: wire::Spec + 'd,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>>,
{
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, route::KeyTag<ID>, Self, W>,
        reqs: &mut request::Requests<'_, '_, 'd, Self::Send, route::KeyTag<ID>>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let port = self.root.port();
        let token = reqs.connection();
        let Some((slot, phase, _)) = port.routes.live(token) else {
            return;
        };
        let closing = match phase {
            State::Closing(Closing::Cancel) => {
                Some(close::Reason::Local(close::LocalOrigin::OperationCancelled))
            }
            State::Closing(Closing::Timeout) => {
                Some(close::Reason::Timeout(deadline::Kind::Inbound))
            }
            _ => None,
        };
        if let Some(reason) = closing {
            reqs.close(close::Directive::cut_retry(reason));
            return;
        }
        match port.request_lane(slot.key).drain(reqs) {
            (_, Err(cause)) => {
                reqs.close(close::Directive::cut_retry(close::Reason::Capacity(
                    close::Capacity::Transport,
                )));
                port.fail(token, client::Failure::RequestReserve(cause), reqs.region());
            }
            (true, Ok(Poll::Ready(())))
                if matches!(phase, State::Released)
                    && port.responses.lane(slot.key).depth(reqs.region()) == Depth::ZERO =>
            {
                slot.ready(port, Access::Released);
            }
            _ => {}
        }
    }
}
