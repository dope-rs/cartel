use crate::{
    api::{results, traits::Sealed},
    reply::Error,
    schema,
};
use std::{array::IntoIter, iter::FusedIterator, task::Poll};

pub trait Convert {
    type Output;
    fn try_own(self) -> Self::Output;
}

impl<'d, T: schema::Row, const ID: u8> Convert for Result<results::Row<'_, 'd, T>, Error<'d, ID>> {
    type Output = Result<T, Error<'d, ID>>;
    fn try_own(self) -> Self::Output {
        self?.into_owned().map_err(Error::Decode)
    }
}

impl<'d, T: schema::Row, const ID: u8> Convert
    for Result<results::Collection<'_, 'd, T, ID>, Error<'d, ID>>
{
    type Output = Result<Vec<T>, Error<'d, ID>>;
    fn try_own(self) -> Self::Output {
        self?.into_owned().map_err(Error::Decode)
    }
}

impl<'d, T: schema::Row, const ID: u8> Convert
    for Result<Option<results::Row<'_, 'd, T>>, Error<'d, ID>>
{
    type Output = Result<Option<T>, Error<'d, ID>>;
    fn try_own(self) -> Self::Output {
        self?
            .map(results::Row::<T>::into_owned)
            .transpose()
            .map_err(Error::Decode)
    }
}

#[doc(hidden)]
pub trait Project<T>: Default + Sealed {
    type Output;
    type Batch<const N: usize>: From<IntoIter<T, N>>;
    fn finish(reply: Poll<T>) -> Poll<Self::Output>;
}

impl<T> Project<T> for () {
    type Output = T;
    type Batch<const N: usize> = IntoIter<T, N>;
    fn finish(reply: Poll<T>) -> Poll<T> {
        reply
    }
}

#[doc(hidden)]
#[derive(Default)]
pub struct Value;
impl Sealed for Value {}

impl<T: Convert> Project<T> for Value {
    type Output = T::Output;
    type Batch<const N: usize> = Values<T, N>;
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
    type Item = R::Output;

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
    fn last(mut self) -> Option<Self::Item> {
        self.nth(self.len().checked_sub(1)?)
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
