//! Redis EVAL requests and their borrowed invocation contract.

use crate::request::{self, encode::Length};
use std::{convert::Infallible, num, ops::Index};

/// A complete Redis EVAL invocation whose backing bytes remain owned by the
/// caller until eager request encoding has completed.
pub trait Invocation {
    type Key: AsRef<[u8]>;
    type Argument: request::Bulk;

    fn script(&self) -> &[u8];
    fn keys(&self) -> &[Self::Key];
    fn arguments(&self) -> &[Self::Argument];

    fn wire_len(&self) -> Result<usize, request::Error> {
        Length::eval(self.script(), self.keys(), self.arguments()).map(Length::get)
    }

    fn prepare(&self) -> Result<Prepared<'_, Self::Key, Self::Argument>, request::Error> {
        let (source, keys, args) = (self.script(), self.keys(), self.arguments());
        Ok(Prepared {
            length: Length::eval(source, keys, args)?,
            source,
            keys,
            args,
        })
    }
}

impl<S: ?Sized, K: ?Sized, A: ?Sized> Invocation for (&S, &K, &A)
where
    S: AsRef<[u8]>,
    K: Index<usize> + AsRef<[<K as Index<usize>>::Output]>,
    <K as Index<usize>>::Output: AsRef<[u8]> + Sized,
    A: Index<usize> + AsRef<[<A as Index<usize>>::Output]>,
    <A as Index<usize>>::Output: request::Bulk + Sized,
{
    type Key = <K as Index<usize>>::Output;
    type Argument = <A as Index<usize>>::Output;

    fn script(&self) -> &[u8] {
        self.0.as_ref()
    }

    fn keys(&self) -> &[Self::Key] {
        self.1.as_ref()
    }

    fn arguments(&self) -> &[Self::Argument] {
        self.2.as_ref()
    }
}

impl Invocation for Infallible {
    type Key = [u8; 0];
    type Argument = [u8; 0];

    fn script(&self) -> &[u8] {
        match *self {}
    }

    fn keys(&self) -> &[Self::Key] {
        match *self {}
    }

    fn arguments(&self) -> &[Self::Argument] {
        match *self {}
    }
}

pub struct Prepared<'a, K, A> {
    pub(crate) source: &'a [u8],
    pub(crate) keys: &'a [K],
    pub(crate) args: &'a [A],
    pub(crate) length: Length,
}

impl<K, A> Prepared<'_, K, A> {
    pub const fn wire_len(&self) -> num::NonZero<usize> {
        self.length.nonzero()
    }
}
