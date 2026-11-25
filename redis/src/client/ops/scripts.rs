//! Redis EVAL requests and their borrowed invocation contract.

use crate::request::{self, encode, encode::write::script};

pub use script::wire_len;

/// A complete Redis EVAL invocation whose backing bytes remain owned by the
/// caller until eager request encoding has completed.
pub trait Invocation {
    type Key: AsRef<[u8]>;
    type Argument: request::Bulk;

    fn script(&self) -> &[u8];
    fn keys(&self) -> &[Self::Key];
    fn arguments(&self) -> &[Self::Argument];

    fn wire_len(&self) -> Result<usize, request::Error> {
        script::length(self.script(), self.keys(), self.arguments()).map(encode::Length::get)
    }

    fn prepare(&self) -> Result<Prepared<'_, Self::Key, Self::Argument>, request::Error> {
        let (source, keys, args) = (self.script(), self.keys(), self.arguments());
        Ok(Prepared {
            length: script::length(source, keys, args)?,
            source,
            keys,
            args,
        })
    }
}

impl Invocation for std::convert::Infallible {
    type Key = &'static [u8];
    type Argument = &'static [u8];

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
    pub(crate) length: encode::Length,
}

impl<K, A> Prepared<'_, K, A> {
    pub const fn wire_len(&self) -> std::num::NonZero<usize> {
        self.length.nonzero()
    }
}
