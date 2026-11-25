use crate::port::Instance;
use crate::protocol::value::decode;
use crate::protocol::value::decode::checked;
use crate::reply::{Error, server};
use crate::{api, port::replies, schema};
use cartel_core::reply::usage;
use dope_fiber::abi;
use dope_fiber::context;
use dope_fiber::wait;
use std::{marker, task::Poll};

pub mod group;
pub mod source;

use group::{Diagnostics, Outcome, Position, Sync};

pub(super) trait First<P>: Sized {
    fn from_first(payload: Option<P>) -> Result<Self, crate::Error>;
}

pub(in crate::api) type FirstResult<'d, P, T, const ID: u8, const SCALAR: bool = false> =
    Result<Option<Row<P, T, SCALAR>>, Error<'d, ID>>;

pub(in crate::api) type GroupResult<'d, T, D, const N: usize, const ID: u8> =
    Result<[T; N], GroupFailure<'d, T, D, N, ID>>;

/// One row retaining its original immutable payload and reply credits.
pub struct Row<P, T, const SCALAR: bool = false> {
    payload: P,
    marker: marker::PhantomData<fn() -> T>,
}

/// Owns immutable retained rows whose complete static field description was validated.
#[repr(transparent)]
pub struct Validated<T>(T);

impl<P, T, const SCALAR: bool> From<P> for Row<P, T, SCALAR> {
    fn from(data: P) -> Self {
        Self {
            payload: data,
            marker: marker::PhantomData,
        }
    }
}

impl<P, T, const SCALAR: bool> First<P> for Option<Row<P, T, SCALAR>> {
    fn from_first(payload: Option<P>) -> Result<Self, crate::Error> {
        Ok(payload.map(Row::from))
    }
}

impl<P, T> First<P> for Row<P, T> {
    fn from_first(payload: Option<P>) -> Result<Self, crate::Error> {
        payload.map(Self::from).ok_or(crate::Error::NotFound)
    }
}

impl<P: source::Payload, T: schema::Project> Row<P, T> {
    pub fn decode(&self) -> Result<T::View<'_>, crate::Error> {
        decode::RowReader::for_row::<T>(self.payload.wire())?.view::<T>()
    }

    pub fn into_owned(self) -> Result<T, crate::Error> {
        decode::RowReader::for_row::<T>(self.payload.wire())?.into_owned::<T>()
    }
}

impl<P: source::Payload, T: schema::Project> Row<P, T, true> {
    pub fn decode(&self) -> Result<Option<T::View<'_>>, crate::Error> {
        decode::RowReader::nullable(self.payload.wire())?
            .map(decode::RowReader::view::<T>)
            .transpose()
    }

    pub fn into_owned(self) -> Result<Option<T>, crate::Error> {
        decode::RowReader::nullable(self.payload.wire())?
            .map(decode::RowReader::into_owned::<T>)
            .transpose()
    }
}

impl<P: source::Payload, T: schema::Project, const SCALAR: bool> Row<P, T, SCALAR> {
    pub fn validate(self) -> Result<Validated<Self>, crate::Error>
    where
        T::Fields: checked::Fields,
    {
        checked::validate::<T>(self.payload.wire())?;
        Ok(Validated(self))
    }
}

impl<P: source::Payload, T, const SCALAR: bool> Validated<Row<P, T, SCALAR>>
where
    T: schema::Project<Fields: checked::Fields>,
{
    pub fn view<'row>(&'row self) -> T::View<'row> {
        // SAFETY: this owner keeps the exact validated immutable payload retained.
        unsafe { checked::read::<T>(self.0.payload.as_slice()) }
    }

    pub fn payload_len(&self) -> usage::Bytes {
        usage::Bytes::new(self.0.payload.as_slice().len())
    }
}

/// Completed rows retaining their original batch and retirement owner.
pub struct Collection<B, T> {
    batch: B,
    marker: marker::PhantomData<fn() -> T>,
}

impl<B: source::Batch, T: schema::Project> Collection<B, T> {
    pub fn iter<'rows>(&'rows self) -> impl Iterator<Item = Result<T::View<'rows>, crate::Error>> {
        self.batch
            .iter()
            .map(|wire| decode::RowReader::for_row::<T>(wire)?.view::<T>())
    }

    pub fn usage(&self) -> usage::Usage {
        self.batch.usage()
    }

    pub fn len(&self) -> usage::Values {
        self.usage().values()
    }

    pub(in crate::api) const fn new(batch: B) -> Self {
        Self {
            batch,
            marker: marker::PhantomData,
        }
    }

    pub fn into_owned(self) -> Result<Vec<T>, crate::Error> {
        self.batch.into_owned()
    }

    pub fn validate(self) -> Result<Validated<Self>, crate::Error>
    where
        T::Fields: checked::Fields,
    {
        for row in self.batch.iter() {
            checked::validate::<T>(row)?;
        }
        Ok(Validated(self))
    }
}

impl<B: source::Batch, T> Validated<Collection<B, T>>
where
    T: schema::Project<Fields: checked::Fields>,
{
    pub fn iter<'rows>(
        &'rows self,
    ) -> std::iter::Map<
        B::Iter<'rows>,
        impl FnMut(crate::protocol::Wire<'rows>) -> T::View<'rows> + Copy,
    > {
        self.0.batch.iter().map(|row| {
            // SAFETY: the iterator borrows only the validated owner's immutable batch.
            unsafe { checked::read::<T>(row.as_slice()) }
        })
    }

    pub fn len(&self) -> usage::Values {
        self.0.len()
    }

    pub fn payload_len(&self) -> usage::Bytes {
        self.0.usage().bytes()
    }
}

#[pin_project::pin_project]
pub struct Next<'app, 'port: 'app, 'd: 'port, B: ?Sized, I, const ID: u8 = 0>
where
    I: Instance<Queries: 'd> + 'd,
{
    pub(super) client: api::Context<'app, 'port, 'd, B, I, ID>,
    #[pin]
    pub(super) waiter: wait::Waiter<'app, 'd>,
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I: Instance<Queries: 'd> + 'd, const ID: u8>
    abi::Fiber<'d> for Next<'app, 'port, 'd, B, I, ID>
{
    type Output = Result<crate::reply::Notice<'d>, Error<'d, ID>>;
    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, mut cx) = call.into_parts();
        let this = this.project();
        let waiter = this.waiter.as_ref();
        let s = &this.client.port.shared;
        if let Some(n) = s.notifications.pop(cx.as_mut().region_token()) {
            waiter.unregister();
            return Poll::Ready(Ok(n));
        }
        if let Some(error) = s.failure() {
            waiter.unregister();
            return Poll::Ready(Err(error));
        }
        match s.notifications.try_register(waiter, cx.as_ref()) {
            Ok(()) => Poll::Pending,
            Err(error) => {
                waiter.unregister();
                Poll::Ready(Err(crate::reply::Error::Wait(error)))
            }
        }
    }
}

/// Every observed outcome and diagnostic from one unsuccessful Sync group.
///
/// `cause` retains admission, capacity, timeout or transport failures alongside
/// command and server failures, even when all commands completed before timeout.
pub struct GroupFailure<'d, T, D, const N: usize, const ID: u8 = 0> {
    pub(crate) outcomes: [Outcome<T, replies::ReplyFailure<'d>>; N],
    pub(crate) diagnostics: D,
    pub(crate) sync: Option<Result<(), Error<'d, ID>>>,
    pub(crate) cause: Option<Error<'d, ID>>,
}

impl<'d, T, D, const N: usize, const ID: u8> GroupFailure<'d, T, D, N, ID> {
    pub fn outcomes(&self) -> &[Outcome<T, replies::ReplyFailure<'d>>; N] {
        &self.outcomes
    }

    pub fn diagnostics(&self) -> &D {
        &self.diagnostics
    }

    pub fn sync(&self) -> Sync {
        match self.sync {
            Some(Ok(())) => Sync::Complete,
            _ => Sync::Unobserved,
        }
    }

    /// A failure that ended admission or the caller's wait, including timeout.
    /// Any failure already posted to the Sync response remains separately available.
    pub fn cause(&self) -> Option<&Error<'d, ID>> {
        self.cause.as_ref()
    }

    /// The exact failure posted to the terminal Sync response, if observed.
    /// This is preserved even when the caller's deadline also expired.
    pub fn sync_error(&self) -> Option<&Error<'d, ID>> {
        self.sync.as_ref()?.as_ref().err()
    }
}

impl<T, D: Diagnostics, const N: usize, const ID: u8> GroupFailure<'_, T, D, N, ID> {
    /// Borrows the first exact server diagnostic associated with this command.
    pub fn diagnostic(&self, index: usize) -> Option<server::Fields<'_>> {
        self.diagnostics
            .iter()
            .find(|entry| entry.position == Position::Command(index))
            .map(|entry| entry.fields)
    }
}
