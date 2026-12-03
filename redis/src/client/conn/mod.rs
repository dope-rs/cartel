use dope::{core::driver::route, manifold::client::conn};

use crate::{
    client,
    port::{command::Command, routes::slot},
    request::encode,
    value::{self, reply},
};

pub(super) mod acquire;

/// An exclusive lease of one exact Redis connection generation.
///
/// Deliberately neither `Copy` nor `Clone`; calls borrow it mutably until completion,
/// so connection-local observations cannot hop to another pool lane or overlap.
///
#[must_use = "a Redis connection lease releases its exact generation when dropped"]
pub struct Connection<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> {
    redis: client::Redis<'app, 's, 'd, B, ID>,
    slot: slot::Bound<'app, 'd, ID>,
}

impl<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> Connection<'app, 's, 'd, B, ID> {
    pub fn command<'lease, R, const N: usize>(
        &'lease mut self,
        args: &[&[u8]; N],
    ) -> Command<
        'app,
        's,
        'd,
        &'lease mut Self,
        Result<R, reply::Failure<crate::Error<'d, ID>, value::Bytes<'app, 'd>>>,
        ID,
    >
    where
        's: 'app,
        'd: 's,
    {
        let redis = self.redis();
        let frame = match redis.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame).command(args),
            Err(cause) => return Command::rejected(self, cause),
        };
        Command::new(self, frame, redis.port.deadline)
    }

    pub(crate) const fn new(
        redis: client::Redis<'app, 's, 'd, B, ID>,
        slot: slot::Bound<'app, 'd, ID>,
    ) -> Self {
        Self { redis, slot }
    }

    pub(crate) const fn redis(&self) -> client::Redis<'app, 's, 'd, B, ID> {
        self.redis
    }

    pub(crate) const fn target(&self) -> conn::Id<'d, route::KeyTag<ID>> {
        self.slot.connection()
    }
}

impl<B: ?Sized, const ID: u8> Drop for Connection<'_, '_, '_, B, ID> {
    fn drop(&mut self) {
        self.redis.port.release(&self.slot);
    }
}

impl<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> AsRef<crate::Port<'s, 'd, ID>>
    for Connection<'app, 's, 'd, B, ID>
{
    fn as_ref(&self) -> &crate::Port<'s, 'd, ID> {
        &self.redis.port
    }
}

const _: () = assert!(std::mem::size_of::<Connection<'_, '_, '_, (), 0>>() == 40);
