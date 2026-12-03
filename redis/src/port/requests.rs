use std::num;

use cartel_core::frame::Sensitivity;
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
        let buf = self.direct.acquire().ok_or(Error::Entries {
            required: num::NonZero::<usize>::MIN,
        })?;
        Ok(buf)
    }

    pub(crate) fn bulk(&self, required: num::NonZero<usize>) -> Result<&pool::Pool, Error> {
        use o3::buffer::write::consume;

        let pool = self
            .bulk
            .as_ref()
            .ok_or_else(|| Error::Capacity(consume::Error::empty(required)))?;
        consume::Error::check(required.get(), pool.capacity().get() as usize)
            .map_err(Error::Capacity)?;
        Ok(pool)
    }

    pub(crate) fn bind_bulk(
        &self,
        length: encode::Length,
    ) -> Result<pool::Limit<&pool::Pool, Sensitivity>, Error> {
        use o3::buffer::write::consume;

        let pool = self
            .bulk
            .as_ref()
            .ok_or_else(|| Error::Capacity(consume::Error::empty(length.nonzero())))?;
        pool::Limit::try_bind(pool, length.get(), Sensitivity::Plain)
            .map_err(|(_, cause)| Error::Capacity(cause))
    }

    pub(crate) fn sized(
        &self,
        length: encode::Length,
    ) -> Result<pool::Limit<pool::Span, Sensitivity>, Error> {
        match Self::acquire(&self.direct, length) {
            Err(Error::Capacity(error)) => match self.bulk.as_ref() {
                Some(pool) => Self::acquire(pool, length),
                None => Err(Error::Capacity(error)),
            },
            result => result,
        }
    }

    fn acquire(
        pool: &pool::Pool,
        length: encode::Length,
    ) -> Result<pool::Limit<pool::Span, Sensitivity>, Error> {
        pool::Limit::try_acquire(pool, length.get(), Sensitivity::Plain).map_err(|(_, cause)| {
            match cause {
                pool::Error::Capacity(cause) => Error::Capacity(cause),
                pool::Error::Empty => Error::Entries {
                    required: num::NonZero::<usize>::MIN,
                },
            }
        })
    }
}

impl<
    'w,
    'r: 'w,
    's,
    'd: 'w,
    P: 'r,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Requests<'w, 'd, W, route::KeyTag<ID>> for Plan<I, EXPECTED, COUNT, &'r P>
where
    'd: 's,
    's: 'r,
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
        let result = {
            let Some((conn, _)) = port.routes.bound(token) else {
                return;
            };
            if let Some(reason) = conn.retry_reason(token) {
                reqs.close(close::Directive::cut_retry(reason));
                return;
            }
            port.request_lane(conn.connection()).drain(reqs).1
        };
        if let Err(cause) = result {
            let cause = client::Failure::RequestReserve(cause);
            reqs.close(close::Directive::cut_retry(cause.close_reason()));
            port.fail(token, cause, reqs.region());
        }
    }
}
