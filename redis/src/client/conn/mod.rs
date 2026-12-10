use crate::{client, port::routes::slot::Slot};

pub(super) mod acquire;
pub mod pushes;
pub mod tx;
use crate::{
    client::ops::{fixed, scripts},
    port::{
        command::{Command, sessions::Change},
        submit,
    },
    protocol::parser::frame::{
        self,
        rows::{Ack, Rows},
    },
    request::{
        self,
        batch::{
            self, Program,
            sealed::frame::{Frame, Path as _},
        },
        encode,
    },
};
use cartel_core::deadline::Start as _;
use dope::core::executor::task::Fiber;
use pushes::Subscription;
use std::mem::{self, MaybeUninit};
use tx::{Error, Transaction};

/// An exclusive lease of one exact Redis connection generation.
///
/// Deliberately neither `Copy` nor `Clone`; calls borrow it mutably until completion,
/// so connection-local observations cannot hop to another pool lane or overlap.
///
#[must_use = "a Redis connection lease releases its exact generation when dropped"]
pub struct Connection<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> {
    redis: client::Redis<'app, 's, 'd, B, ID>,
    pub(crate) slot: Slot<'app, 'd, ID>,
}

impl<B: ?Sized, const ID: u8> Drop for Connection<'_, '_, '_, B, ID> {
    fn drop(&mut self) {
        self.slot.release::<false>(self.as_ref());
    }
}

impl<'app, 's, 'd, B: ?Sized, const ID: u8> AsRef<&'app crate::Port<'s, 'd, ID>>
    for Connection<'app, 's, 'd, B, ID>
{
    fn as_ref(&self) -> &&'app crate::Port<'s, 'd, ID> {
        &self.redis.port
    }
}

const _: () = assert!(std::mem::size_of::<Connection<'_, '_, '_, (), 0>>() == 40);

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Connection<'app, 's, 'd, B, ID> {
    pub fn eval<R>(
        &mut self,
        call: &scripts::Prepared<'_, impl scripts::Sequence, impl scripts::Sequence>,
    ) -> client::Response<'app, 's, 'd, &mut Self, R, ID> {
        let port = *self.as_ref();
        call.issue(self, port.requests.acquire(call.length), port.deadline)
    }

    pub fn subscribe(
        mut self,
        channel: &[u8],
    ) -> impl Fiber<
        'd,
        Output = Result<Subscription<'app, 's, 'd, B, ID>, crate::ReplyFailure<'app, 'd, ID>>,
    > {
        dope_fiber::fiber!('d => async move {
            self.slot.subscribe()?;
            let port = *self.as_ref();
            let bytes = port.requests.frame().map_err(crate::Error::Request)?;
            let wire = encode::Encoder::new(bytes).slices::<false, 1>(&[b"SUBSCRIBE"], &[channel]);
            let call: crate::Response<'app, 's, 'd, _, frame::Response<'s, 'app, 'd, ID>, ID> =
                Command::new(&mut self, wire, port.deadline);
            let reply = call.await?;
            if !self.slot.is_listening() || !pushes::is_ack(&reply, channel) {
                return Err(crate::Error::UnexpectedResponse.into());
            }
            drop(reply);
            Ok(Subscription::new(self))
        })
    }

    fn begin(&mut self) -> client::Response<'app, 's, 'd, Change<&mut Self, true>, Ack, ID> {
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
            let port = *self.as_ref();
            let lane = port.lane(self.slot.connection()).group::<N>()
                .map_err(|cause| Error::Exec(crate::Error::Reply(cause).into()))?;
            let mut scratch = P::SCRATCH;
            let batch = Frame::bind(program, &mut scratch, &port.requests).map_err(Error::request)?;
            if BEGIN {
                self.begin().await.map_err(Error::Begin)?;
            }
            let alarm = port.deadline.reserve()
                .map_err(|cause| Error::Exec(crate::Error::Deadline(cause).into()))?;
            let frame = batch.acquire().ok_or_else(|| Error::request(request::Error::NO_FRAME))?;
            let frame = P::Path::encode(frame).map_err(|cause| {
                port.activity.wake_send();
                Error::request(cause)
            })?;
            let mut storage = MaybeUninit::uninit();
            let group = submit::Submit::new(&self, lane, &alarm, frame, &mut storage)
                .await.map_err(|cause| Error::Exec(cause.into()))?;
            let response = submit::receive(&self, &alarm, group).await?;
            let value = frame::raw::finish::<P::Shape, F, ID, N>(response).map_err(Error::Exec)?;
            drop(alarm);
            self.slot.release::<true>(port);
            mem::forget(self);
            Ok(value)
        })
    }
}
