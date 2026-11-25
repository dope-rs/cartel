use crate::client::ReplyError;
use crate::port::schedule;
use crate::{api, client};
use crate::{request::encode, value};
use client::dispatch::command;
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
    fn dispatch<'lease, R, const N: usize>(
        &'lease mut self,
        args: &[&[u8]; N],
    ) -> command::Command<
        'app, 's, 'd, &'lease mut schedule::Lease<'app, 's, 'd, B, ID>, R, ID,
    >
    where
        R: api::decode::Decode<client::Redis<'app, 's, 'd, B, ID>> + 'lease,
    {
        let redis = self.lease.redis();
        let frame = match redis.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame).command(args),
            Err(cause) => return command::Command::<_, R, ID>::rejected(&mut self.lease, cause),
        };
        command::Command::<_, R, ID>::new(&mut self.lease, frame, redis.port.deadline)
    }
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> api::Connection<'d, ID>
    for Connection<'app, 's, 'd, B, ID>
{
    type Error = ReplyError<'app, 'd, ID>;
    type Bytes = value::Bytes<'app, 'd>;

    fn ping(
        &mut self,
    ) -> impl abi::Fiber<'d, Output = Result<(), ReplyError<'app, 'd, ID>>> + '_ {
        self.dispatch::<(), _>(&[b"PING"])
    }

    fn client_id(
        &mut self,
    ) -> impl abi::Fiber<'d, Output = Result<i64, ReplyError<'app, 'd, ID>>> + '_ {
        self.dispatch::<i64, _>(&[b"CLIENT".as_slice(), b"ID"])
    }

    fn client_name(
        &mut self,
    ) -> impl abi::Fiber<
        'd,
        Output = Result<Option<value::Bytes<'app, 'd>>, ReplyError<'app, 'd, ID>>,
    > + '_ {
        self.dispatch::<api::decode::MaybeBytes, _>(&[b"CLIENT".as_slice(), b"GETNAME"])
    }
}
