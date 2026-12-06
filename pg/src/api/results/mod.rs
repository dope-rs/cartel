use crate::api::traits::Sealed;
use crate::schema::{result, retained};
use crate::{
    port::{Instance, Port},
    reply::Error,
};
use dope::core::executor::task::{Fiber, context, wait};
use std::{marker::PhantomData, task::Poll};
pub mod group;
pub mod owned;
mod sealed;
use crate::{port::replies, protocol::value::decode, schema};
use cartel_core::reply::{self, usage};

type Storage<'port, 'd> = reply::Batch<
    'port,
    'd,
    crate::ReplyRow<'d>,
    usage::Counted,
    replies::ReplyFailure<'d>,
    replies::Tag<'d>,
>;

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

impl<'p, 'd, T> From<crate::Node<'p, 'd>> for Row<'p, 'd, T> {
    fn from(node: crate::Node<'p, 'd>) -> Self {
        Self::from(replies::Payload::from_node(node))
    }
}

impl<T: schema::Row> Row<'_, '_, T> {
    pub fn decode(&self) -> Result<T::View<'_>, crate::Error> {
        decode::RowReader::for_row::<T>(self.payload.wire())?.view::<T>()
    }

    pub fn into_owned(self) -> Result<T, crate::Error> {
        decode::RowReader::for_row::<T>(self.payload.wire())?.into_owned::<T>()
    }
}

impl<T: schema::Row> Row<'_, '_, T, true> {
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

impl<'p, 'd, T: retained::Retain> Row<'p, 'd, T> {
    pub fn try_retain(self) -> Result<T::Retained<'p, 'd>, crate::Error> {
        let source = self.payload.into_source()?;
        let reader = decode::RowReader::for_row::<T>(source.wire())?;
        retained::Reader::decode::<T>(reader, source.bytes())
    }
}

impl<'p, 'd, T: retained::Retain> Row<'p, 'd, T, true> {
    pub fn try_retain(self) -> Result<Option<T::Retained<'p, 'd>>, crate::Error> {
        let source = self.payload.into_source()?;
        decode::RowReader::nullable(source.wire())?
            .map(|reader| retained::Reader::decode::<T>(reader, source.bytes()))
            .transpose()
    }
}

impl<T: schema::Row, const SCALAR: bool> Row<'_, '_, T, SCALAR> {
    pub fn validate(self) -> Result<(), crate::Error> {
        let wire = self.payload.wire();
        if SCALAR {
            decode::RowReader::nullable(wire)?.map_or(Ok(()), decode::RowReader::validate::<T>)
        } else {
            decode::RowReader::for_row::<T>(wire)?.validate::<T>()
        }
    }
}

impl<'port, 'd, T: schema::Row> Collection<'port, 'd, T> {
    pub(crate) const fn new(batch: Storage<'port, 'd>) -> Self {
        Self {
            batch,
            marker: PhantomData,
        }
    }

    pub fn iter<'rows>(&'rows self) -> impl Iterator<Item = Result<T::View<'rows>, crate::Error>> {
        sealed::Rows::new(&self.batch)
            .map(|wire| decode::RowReader::for_row::<T>(wire)?.view::<T>())
    }

    pub fn usage(&self) -> usage::Usage {
        self.batch.usage()
    }

    pub fn len(&self) -> usize {
        self.usage().values()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn into_owned(self) -> Result<Vec<T>, crate::Error> {
        sealed::owned(self.batch)
    }

    pub fn validate(self) -> Result<(), crate::Error> {
        for row in sealed::Rows::new(&self.batch) {
            decode::RowReader::for_row::<T>(row)?.validate::<T>()?;
        }
        Ok(())
    }
}

pub trait First<'port, 'd>: Sealed + Sized {
    type Row: schema::Row;
    type Shape: result::Shape;
    fn from_first(payload: Option<replies::Payload<'port, 'd>>) -> Result<Self, crate::Error>;
}

impl<T, const SCALAR: bool> Sealed for Row<'_, '_, T, SCALAR> {}
impl<T, const SCALAR: bool> Sealed for Option<Row<'_, '_, T, SCALAR>> {}

impl<'port, 'd, T: schema::Row, const SCALAR: bool> First<'port, 'd>
    for Option<Row<'port, 'd, T, SCALAR>>
{
    type Row = T;
    type Shape = result::Rows<SCALAR>;
    fn from_first(payload: Option<replies::Payload<'port, 'd>>) -> Result<Self, crate::Error> {
        Ok(payload.map(Row::from))
    }
}

impl<'port, 'd, T: schema::Row> First<'port, 'd> for Row<'port, 'd, T> {
    type Row = T;
    type Shape = result::Rows;
    fn from_first(payload: Option<replies::Payload<'port, 'd>>) -> Result<Self, crate::Error> {
        payload.map(Self::from).ok_or(crate::Error::NotFound)
    }
}

#[pin_project::pin_project]
pub struct Next<'app, 'port: 'app, 'd: 'port, I, const ID: u8 = 0>
where
    I: Instance<Queries: 'd>,
{
    pub(super) port: &'port Port<'d, I, ID>,
    #[pin]
    pub(super) waiter: wait::Waiter<'app, 'd>,
}

impl<'d, I: Instance<Queries: 'd>, const ID: u8> Fiber<'d> for Next<'_, '_, 'd, I, ID> {
    type Output = Result<crate::reply::Notice<'d>, Error<'d, ID>>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let waiter = this.waiter.as_ref();
        let s = &this.port.shared;
        if let Some(n) = s.notifications.pop(cx.region_token()) {
            waiter.unregister();
            return Poll::Ready(Ok(n));
        }
        if let Some(error) = s.failure() {
            waiter.unregister();
            return Poll::Ready(Err(error));
        }
        match s.notifications.try_register(waiter, cx) {
            Ok(()) => Poll::Pending,
            Err(error) => {
                waiter.unregister();
                Poll::Ready(Err(crate::reply::Error::Wait(error)))
            }
        }
    }
}
