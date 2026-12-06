use dope::{
    core::driver::{route, schedule::ready},
    manifold::client::conn,
};

use crate::{client, port::routes::slot};

pub(super) mod acquire;
pub mod tx;
use crate::{
    client::ops::fixed,
    port::{command::sessions::Change, submit},
    protocol::parser::frame::rows::{self, Ack, Rows},
    request::{
        self,
        batch::{self, Program},
        encode::{self, Length, Writer},
    },
};
use cartel_core::deadline::Start as _;
use dope::core::executor::task::Fiber;
use std::mem::MaybeUninit;
use tx::{Error, Transaction};

/// An exclusive lease of one exact Redis connection generation.
///
/// Deliberately neither `Copy` nor `Clone`; calls borrow it mutably until completion,
/// so connection-local observations cannot hop to another pool lane or overlap.
///
#[must_use = "a Redis connection lease releases its exact generation when dropped"]
pub struct Connection<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> {
    redis: client::Redis<'app, 's, 'd, B, ID>,
    pub(crate) slot: slot::Bound<'app, 'd, ID>,
}

impl<'app, 's, 'd, B: ?Sized, const ID: u8> Connection<'app, 's, 'd, B, ID> {
    pub(crate) const fn new(
        redis: client::Redis<'app, 's, 'd, B, ID>,
        slot: slot::Bound<'app, 'd, ID>,
    ) -> Self {
        Self { redis, slot }
    }

    pub(crate) const fn redis(&self) -> client::Redis<'app, 's, 'd, B, ID> {
        self.redis
    }

    pub(crate) const fn id(&self) -> conn::Id<'d, route::KeyTag<ID>> {
        self.slot.connection()
    }

    pub(crate) fn target(&self) -> Option<(conn::Id<'d, route::KeyTag<ID>>, ready::Target<'d>)> {
        let (id, ready) = self.slot.target::<true>()?;
        (id == self.slot.connection()).then_some((id, ready))
    }
}

impl<B: ?Sized, const ID: u8> Drop for Connection<'_, '_, '_, B, ID> {
    fn drop(&mut self) {
        self.slot.release(&self.redis.port);
    }
}

impl<'s, 'd, B: ?Sized, const ID: u8> AsRef<crate::Port<'s, 'd, ID>>
    for Connection<'_, 's, 'd, B, ID>
{
    fn as_ref(&self) -> &crate::Port<'s, 'd, ID> {
        &self.redis.port
    }
}

const _: () = assert!(std::mem::size_of::<Connection<'_, '_, '_, (), 0>>() == 40);

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Connection<'app, 's, 'd, B, ID> {
    fn begin(&mut self) -> client::Response<'app, 's, 'd, Change<&mut Self, true>, Ack<false>, ID> {
        fixed(Change::new(self), b"*1\r\n$5\r\nMULTI\r\n")
    }

    pub fn multi(
        mut self,
    ) -> impl Fiber<
        'd,
        Output = Result<Transaction<'app, 's, 'd, B, ID>, crate::ReplyFailure<'app, 'd, ID>>,
    > {
        dope_fiber::fiber!('d => async move {
            self.begin().await?;
            Ok(tx::Transaction(self))
        })
    }
    pub fn transaction<const N: usize, P: Program, F: Rows<P::Shape>>(
        self,
        program: batch::Plan<P, F, N>,
    ) -> impl Fiber<'d, Output = client::Outcome<'s, 'app, 'd, P::Shape, F, ID>> {
        self.execute::<true, N, P, F>(program.0)
    }

    fn execute<const BEGIN: bool, const N: usize, P: Program, F: Rows<P::Shape>>(
        mut self,
        program: P,
    ) -> impl Fiber<'d, Output = client::Outcome<'s, 'app, 'd, P::Shape, F, ID>> {
        dope_fiber::fiber!('d => async move {
            let port = *self.redis.port;
            let lane = port.lane(self.id()).group::<N>()
                .map_err(|cause| Error::Exec(crate::Error::Reply(cause).into()))?;
            let mut scratch = P::SCRATCH;
            let (length, measured) = program.measure(Length::literal(encode::EXEC), &mut scratch)
                .map_err(Error::request)?;
            let pool = port.requests.bind(length).map_err(Error::request)?;
            if BEGIN {
                self.begin().await.map_err(Error::Begin)?;
            }
            let alarm = port.deadline.reserve()
                .map_err(|cause| Error::Exec(crate::Error::Deadline(cause).into()))?;
            let frame = pool.acquire().ok_or_else(|| Error::request(request::Error::NO_FRAME))?;
            let frame = Writer::new(frame).transaction(program, measured).map_err(|cause| {
                port.activity.wake_send();
                Error::request(cause)
            })?;
            let mut storage = MaybeUninit::uninit();
            let group = submit::Submit::new(&self, lane, &alarm, frame, &mut storage)
                .await.map_err(|cause| Error::Exec(cause.into()))?;
            let response = submit::receive(&self, &alarm, group).await?;
            let value = rows::finish::<P::Shape, F, ID, N>(response).map_err(Error::Exec)?;
            self.slot.settle(false);
            Ok(value)
        })
    }
}
