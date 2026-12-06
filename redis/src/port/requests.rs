use std::num;

use o3::{alloc, buffer::pool};

use crate::port::app::Root;
use crate::protocol::parser::frame::Plan;
use crate::{
    Port,
    client::{self, ops::scripts::Invocation, settings},
    request::{Error, encode},
};
use dope::{
    core::driver::route,
    manifold::{
        client::{
            app::{self, request},
            close, session,
        },
        network::wire,
    },
};
use o3::base::cell::region;

pub(crate) struct Pools {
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

    pub(crate) fn bulk(&self, required: num::NonZero<usize>) -> Result<&pool::Pool, Error> {
        Ok(self.bind_bulk(required)?.into_parts().0)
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

    pub(crate) fn bind(
        &self,
        length: encode::Length,
    ) -> Result<pool::Limit<&pool::Pool, ()>, Error> {
        match (Self::limit(&self.direct, length.nonzero()), &self.bulk) {
            (Err(_), Some(pool)) => Self::limit(pool, length.nonzero()),
            (direct, _) => direct,
        }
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
    I: Invocation + Unpin + 'r,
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
        let result = match port.routes.request(token) {
            Some(Ok(id)) => port.request_lane(id).drain(reqs).1,
            Some(Err(reason)) => {
                reqs.close(close::Directive::cut_retry(reason));
                return;
            }
            None => return,
        };
        if let Err(cause) = result {
            let cause = client::Failure::RequestReserve(cause);
            reqs.close(close::Directive::cut_retry(cause.close_reason()));
            port.fail(token, cause, reqs.region());
        }
    }
}
