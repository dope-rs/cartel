use crate::port::schedule;
use crate::request::encode;
use crate::{client, value};
use client::Command;
use dope_fiber::abi;

pub(super) mod acquire;

/// An exclusive lease of one exact Redis connection generation.
///
/// Deliberately neither `Copy` nor `Clone`; calls borrow it mutably until completion,
/// so connection-local observations cannot hop to another pool lane or overlap.
///
pub struct Connection<'app, 's, 'd: 'app, B: ?Sized, const ID: u8 = 0> {
    pub(super) lease: schedule::Lease<'app, 's, 'd, B, ID>,
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Connection<'app, 's, 'd, B, ID> {
    pub fn command<'lease, R, const N: usize>(
        &'lease mut self,
        args: &[&[u8]; N],
    ) -> impl abi::Fiber<'d, Output = Result<R, client::ReplyError<'app, 'd, ID>>>
    + use<'lease, 'app, 's, 'd, B, R, ID, N>
    where
        R: for<'id, 'out> TryFrom<value::Input<'id, 'out, 's, 'app, 'd, ID>>,
        for<'id, 'out> <R as TryFrom<value::Input<'id, 'out, 's, 'app, 'd, ID>>>::Error:
            Into<client::ReplyError<'app, 'd, ID>>,
    {
        let redis = self.lease.redis();
        let frame = match redis.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame).command(args),
            Err(cause) => return Command::<_, R, ID>::rejected(&mut self.lease, cause),
        };
        Command::<_, R, ID>::new(&mut self.lease, frame, redis.port.deadline)
    }
}
