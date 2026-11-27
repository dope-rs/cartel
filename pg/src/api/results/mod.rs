use crate::{
    api,
    port::Instance,
    reply::{Error, server},
};
use dope_fiber::{abi, context, wait};
use std::{marker::PhantomData, task::Poll};
pub mod group;
use crate::{
    port::replies,
    protocol::{
        self,
        value::decode::{self, checked},
    },
    schema,
};
use cartel_core::reply::{self, usage};
use group::{Outcome, Position, Sync};
use o3::buffer::bytes::bounded;

type Storage<'port, 'd> =
    reply::Batch<'port, 'd, replies::Row<'d>, replies::ReplyFailure<'d>, replies::Tag<'d>>;

/// One row retaining its original immutable payload and reply credits.
pub struct Row<'port, 'd, T, const SCALAR: bool = false> {
    payload: replies::Payload<'port, 'd>,
    marker: PhantomData<fn() -> T>,
}

/// Completed rows retaining their original batch and retirement owner.
pub struct Collection<'port, 'd, T> {
    batch: Storage<'port, 'd>,
    marker: PhantomData<fn() -> T>,
}

/// Owns immutable retained rows whose complete static field description was validated.
#[repr(transparent)]
pub struct Validated<T>(T);

impl<'port, 'd, T, const SCALAR: bool> From<replies::Payload<'port, 'd>>
    for Row<'port, 'd, T, SCALAR>
{
    fn from(payload: replies::Payload<'port, 'd>) -> Self {
        Self {
            payload,
            marker: PhantomData,
        }
    }
}

impl<T: schema::Project> Row<'_, '_, T> {
    pub fn decode(&self) -> Result<T::View<'_>, crate::Error> {
        decode::RowReader::for_row::<T>(self.payload.wire())?.view::<T>()
    }

    pub fn into_owned(self) -> Result<T, crate::Error> {
        decode::RowReader::for_row::<T>(self.payload.wire())?.into_owned::<T>()
    }
}

impl<T: schema::Project> Row<'_, '_, T, true> {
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

impl<T: schema::Project, const SCALAR: bool> Row<'_, '_, T, SCALAR> {
    pub fn validate(self) -> Result<Validated<Self>, crate::Error>
    where
        T::Fields: checked::Fields,
    {
        checked::validate::<T>(self.payload.wire())?;
        Ok(Validated(self))
    }
}

impl<T: schema::Project<Fields: checked::Fields>, const SCALAR: bool>
    Validated<Row<'_, '_, T, SCALAR>>
{
    pub fn view<'row>(&'row self) -> T::View<'row> {
        // SAFETY: this owner keeps the exact validated immutable payload retained.
        unsafe { checked::read::<T>(self.0.payload.as_ref()) }
    }

    pub fn payload_len(&self) -> usage::Bytes {
        usage::Bytes::new(self.0.payload.as_ref().len())
    }
}

impl<'port, 'd, T: schema::Project> Collection<'port, 'd, T> {
    pub(in crate::api) const fn new(batch: Storage<'port, 'd>) -> Self {
        Self {
            batch,
            marker: PhantomData,
        }
    }

    fn frames(&self) -> Rows<'_, 'd> {
        Rows {
            groups: self.batch.iter(),
            frames: Frames(&[]),
        }
    }

    pub fn iter<'rows>(&'rows self) -> impl Iterator<Item = Result<T::View<'rows>, crate::Error>> {
        self.frames()
            .map(|wire| decode::RowReader::for_row::<T>(wire)?.view::<T>())
    }

    pub fn usage(&self) -> usage::Usage {
        self.batch.usage()
    }

    pub fn len(&self) -> usage::Values {
        self.usage().values()
    }

    pub fn into_owned(mut self) -> Result<Vec<T>, crate::Error> {
        use o3::alloc::VecExt as _;
        let mut rows =
            Vec::try_new(self.usage().values().get()).map_err(crate::Error::Allocation)?;
        while let Some(front) = self.batch.front() {
            let result = 'decode: {
                for row in Frames(front.as_ref().as_slice()) {
                    let mut reader = match decode::RowReader::for_row::<T>(row) {
                        Ok(reader) => reader,
                        Err(error) => break 'decode Err(error),
                    };
                    let value = match reader.project_owned::<T>() {
                        Ok(value) => value,
                        Err(error) => break 'decode Err(error),
                    };
                    // SAFETY: the completed batch's value credits bound all initialized appends.
                    let insert = unsafe { o3::alloc::raw::Vacant::new(&mut rows) };
                    insert.insert(value);
                    if let Err(error) = reader.finish() {
                        break 'decode Err(error);
                    }
                }
                Ok(())
            };
            drop(front);
            result?;
        }
        Ok(rows)
    }

    pub fn validate(self) -> Result<Validated<Self>, crate::Error>
    where
        T::Fields: checked::Fields,
    {
        for row in self.frames() {
            checked::validate::<T>(row)?;
        }
        Ok(Validated(self))
    }
}

impl<T: schema::Project<Fields: checked::Fields>> Validated<Collection<'_, '_, T>> {
    pub fn iter<'rows>(&'rows self) -> impl Iterator<Item = T::View<'rows>> {
        self.0.frames().map(|row| {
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

struct Frames<'a>(&'a [u8]);

impl<'a> Iterator for Frames<'a> {
    type Item = protocol::Wire<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (header, tail) = self.0.split_first_chunk::<5>()?;
        let length = protocol::frame::declared(header).wrapping_sub(4);
        // SAFETY: Complete::collected admitted this entire frame in the same immutable
        // run. Its body is within tail and inherits the run's u32 extent.
        let row = unsafe {
            let (body, next) = tail.split_at_unchecked(length as usize);
            self.0 = next;
            bounded::raw::Input::new(body)
        };
        Some(protocol::Wire::from_raw(row))
    }
}

struct Rows<'a, 'd> {
    groups: reply::BatchIter<'a, replies::Row<'d>>,
    frames: Frames<'a>,
}

impl<'a, 'd> Iterator for Rows<'a, 'd> {
    type Item = protocol::Wire<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(row) = self.frames.next() {
                return Some(row);
            }
            self.frames = Frames(self.groups.next()?.as_slice());
        }
    }
}

pub(in crate::api) type FirstResult<'port, 'd, T, const ID: u8, const SCALAR: bool = false> =
    Result<Option<Row<'port, 'd, T, SCALAR>>, Error<'d, ID>>;

pub(in crate::api) type GroupResult<'port, 'd, T, const N: usize, const ID: u8> =
    Result<[Row<'port, 'd, T>; N], GroupFailure<'port, 'd, T, N, ID>>;

pub(super) trait First<'port, 'd>: Sized {
    fn from_first(payload: Option<replies::Payload<'port, 'd>>) -> Result<Self, crate::Error>;
}

impl<'port, 'd, T, const SCALAR: bool> First<'port, 'd> for Option<Row<'port, 'd, T, SCALAR>> {
    fn from_first(payload: Option<replies::Payload<'port, 'd>>) -> Result<Self, crate::Error> {
        Ok(payload.map(Row::from))
    }
}

impl<'port, 'd, T> First<'port, 'd> for Row<'port, 'd, T> {
    fn from_first(payload: Option<replies::Payload<'port, 'd>>) -> Result<Self, crate::Error> {
        payload.map(Self::from).ok_or(crate::Error::NotFound)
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
pub struct GroupFailure<'port, 'd, T, const N: usize, const ID: u8 = 0> {
    pub(crate) outcomes: [Outcome<Row<'port, 'd, T>, replies::ReplyFailure<'d>>; N],
    pub(crate) diagnostics: crate::reply::group::Ledger<'port>,
    pub(crate) sync: Option<Result<(), Error<'d, ID>>>,
    pub(crate) cause: Option<Error<'d, ID>>,
}

impl<'port, 'd, T, const N: usize, const ID: u8> GroupFailure<'port, 'd, T, N, ID> {
    pub fn outcomes(&self) -> &[Outcome<Row<'port, 'd, T>, replies::ReplyFailure<'d>>; N] {
        &self.outcomes
    }

    pub fn diagnostics(&self) -> &crate::reply::group::Ledger<'port> {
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

    /// Borrows the first exact server diagnostic associated with this command.
    pub fn diagnostic(&self, index: usize) -> Option<server::Fields<'_>> {
        self.diagnostics
            .iter()
            .find(|entry| entry.position == Position::Command(index))
            .map(|entry| entry.fields)
    }
}
