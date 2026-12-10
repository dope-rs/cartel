//! Redis EVAL requests and their borrowed invocation contract.

use crate::{
    Port,
    port::command::Command,
    request::{
        self, Bulk,
        encode::{EVAL, Length, Writer},
        sequence::Output,
    },
};
use cartel_core::{
    deadline,
    frame::{Buffer, Sensitivity},
};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::pool;
use std::{convert::Infallible, fmt::NumBuffer, num::NonZero, ops::Index};

pub trait Sequence {
    fn count(&self) -> usize;
    fn write<const KEYS: bool, O: Output>(
        &self,
        out: O,
        declared: usize,
    ) -> Result<O, request::Error>;
}

impl<T: Bulk> Sequence for &[T] {
    fn count(&self) -> usize {
        <[T]>::len(self)
    }

    fn write<const KEYS: bool, O: Output>(
        &self,
        mut out: O,
        _: usize,
    ) -> Result<O, request::Error> {
        for item in *self {
            out.bulk::<KEYS>(item)?;
        }
        Ok(out)
    }
}

type PreparedSlices<'a, K, A> = Prepared<'a, &'a [K], &'a [A]>;

/// A complete Redis EVAL invocation whose backing bytes remain owned by the
/// caller until eager request encoding has completed.
pub trait Invocation {
    type Key: AsRef<[u8]>;
    type Argument: request::Bulk;

    fn script(&self) -> &[u8];
    fn keys(&self) -> &[Self::Key];
    fn arguments(&self) -> &[Self::Argument];

    fn wire_len(&self) -> Result<usize, request::Error> {
        self.prepare().map(|call| call.length.get())
    }

    fn prepare(&self) -> Result<PreparedSlices<'_, Self::Key, Self::Argument>, request::Error> {
        Prepared::try_new(self.script(), self.keys(), self.arguments())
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

#[doc(hidden)]
pub trait Initial {
    type Keys<'a>: Sequence
    where
        Self: 'a;
    type Args<'a>: Sequence
    where
        Self: 'a;

    fn prepared(&self) -> Result<&Prepared<'_, Self::Keys<'_>, Self::Args<'_>>, request::Error>;
}

impl Initial for Infallible {
    type Keys<'a> = &'a [[u8; 0]];
    type Args<'a> = Self::Keys<'a>;

    fn prepared(&self) -> Result<&Prepared<'_, Self::Keys<'_>, Self::Args<'_>>, request::Error> {
        match *self {}
    }
}

impl<K: Sequence, A: Sequence> Initial for Result<Prepared<'_, K, A>, request::Error> {
    type Keys<'a>
        = K
    where
        Self: 'a;
    type Args<'a>
        = A
    where
        Self: 'a;

    fn prepared(&self) -> Result<&Prepared<'_, Self::Keys<'_>, Self::Args<'_>>, request::Error> {
        self.as_ref().map_err(|cause| *cause)
    }
}

pub struct Prepared<'a, K, A> {
    source: &'a [u8],
    keys: K,
    args: A,
    key_len: usize,
    count: NonZero<usize>,
    pub(crate) length: Length,
}

impl<K, A> Prepared<'_, K, A> {
    pub const fn wire_len(&self) -> NonZero<usize> {
        self.length.nonzero()
    }
}

impl<'a, K: Sequence, A: Sequence> Prepared<'a, K, A> {
    pub fn try_new(source: &'a [u8], keys: K, args: A) -> Result<Self, request::Error> {
        let key_len = keys.count();
        let arg_len = args.count();
        let (length, count) = Length::script(source, key_len, arg_len)?;
        let length = keys.write::<true, _>(length, key_len)?;
        let length = args.write::<false, _>(length, arg_len)?;
        Ok(Self {
            source,
            keys,
            args,
            key_len,
            count,
            length,
        })
    }

    pub(crate) fn issue<'app, 's: 'app, 'd: 's, T, O, const ID: u8>(
        &self,
        target: T,
        frame: Result<pool::Limit<pool::Span, ()>, request::Error>,
        clock: impl deadline::Start<'d>,
    ) -> Command<'app, 's, 'd, T, O, ID>
    where
        T: AsRef<&'app Port<'s, 'd, ID>>,
    {
        let frame = match frame {
            Ok(frame) => frame,
            Err(error) => return Command::rejected(target, error),
        };
        Command::new(target, self.write(frame), clock)
    }

    pub(crate) fn write(
        &self,
        frame: pool::Limit<pool::Span, ()>,
    ) -> Result<NonEmpty<Buffer>, request::Error> {
        let mut out = Writer::new(frame);
        let mut wire = NumBuffer::new();
        let count = self.count.get();
        out.header_bytes::<false, _>(b'*', count.format_into(&mut wire).as_bytes(), EVAL)?;
        out.bytes(self.source)?;
        out.bytes(self.key_len.format_into(&mut wire).as_bytes())?;
        self.keys.write::<true, _>(&mut out, self.key_len)?;
        self.args
            .write::<false, _>(&mut out, count - 3 - self.key_len)?;
        out.finish(Sensitivity::Plain, Ok(()))
    }
}
