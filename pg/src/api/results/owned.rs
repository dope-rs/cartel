use crate::{api::results, reply, schema};
use std::{array::IntoIter, iter::FusedIterator, task::Poll};

pub enum Error<'d, const ID: u8 = 0> {
    Query(reply::Error<'d, ID>),
    Decode(crate::Error),
}

impl<'d, const ID: u8> From<reply::Error<'d, ID>> for Error<'d, ID> {
    fn from(error: reply::Error<'d, ID>) -> Self {
        Self::Query(error)
    }
}

pub trait Convert {
    type Owned;
    type Error;
    fn try_own(self) -> Result<Self::Owned, Self::Error>;
}

impl<'d, T: schema::Row, const ID: u8> Convert
    for Result<results::Row<'_, 'd, T>, reply::Error<'d, ID>>
{
    type Owned = T;
    type Error = Error<'d, ID>;
    fn try_own(self) -> Result<Self::Owned, Error<'d, ID>> {
        self?.into_owned().map_err(Error::Decode)
    }
}

impl<'d, T: schema::Row, const ID: u8> Convert
    for Result<results::Collection<'_, 'd, T>, reply::Error<'d, ID>>
{
    type Owned = Vec<T>;
    type Error = Error<'d, ID>;
    fn try_own(self) -> Result<Self::Owned, Error<'d, ID>> {
        self?.into_owned().map_err(Error::Decode)
    }
}

impl<'d, T: schema::Row, const ID: u8> Convert
    for Result<Option<results::Row<'_, 'd, T>>, reply::Error<'d, ID>>
{
    type Owned = Option<T>;
    type Error = Error<'d, ID>;
    fn try_own(self) -> Result<Self::Owned, Error<'d, ID>> {
        self?
            .map(results::Row::<T>::into_owned)
            .transpose()
            .map_err(Error::Decode)
    }
}

pub(crate) trait Project<T> {
    type Output;
    fn finish(reply: Poll<T>) -> Poll<Self::Output>;
}

impl<T> Project<T> for () {
    type Output = T;
    fn finish(reply: Poll<T>) -> Poll<T> {
        reply
    }
}

pub(crate) struct Value;

impl<T: Convert> Project<T> for Value {
    type Output = Result<T::Owned, T::Error>;
    fn finish(reply: Poll<T>) -> Poll<Self::Output> {
        reply.map(T::try_own)
    }
}

/// Decodes each selected reply when its value is consumed.
pub struct Values<R, const N: usize>(IntoIter<R, N>);

impl<R, const N: usize> From<IntoIter<R, N>> for Values<R, N> {
    fn from(replies: IntoIter<R, N>) -> Self {
        Self(replies)
    }
}

impl<R: Convert, const N: usize> Iterator for Values<R, N> {
    type Item = Result<R::Owned, R::Error>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(R::try_own)
    }
    fn nth(&mut self, index: usize) -> Option<Self::Item> {
        self.0.nth(index).map(R::try_own)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
    fn count(self) -> usize {
        self.0.len()
    }
    fn last(self) -> Option<Self::Item> {
        self.0.last().map(R::try_own)
    }
}

impl<R: Convert, const N: usize> DoubleEndedIterator for Values<R, N> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.0.next_back().map(R::try_own)
    }
    fn nth_back(&mut self, index: usize) -> Option<Self::Item> {
        self.0.nth_back(index).map(R::try_own)
    }
}

impl<R: Convert, const N: usize> ExactSizeIterator for Values<R, N> {}
impl<R: Convert, const N: usize> FusedIterator for Values<R, N> {}
