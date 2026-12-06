//! Redis EVAL requests and their borrowed invocation contract.

use crate::{
    Port,
    port::command::Command,
    request::{
        self,
        encode::{Complete, EVAL, Length, Writer},
    },
};
use cartel_core::{deadline, frame::Sensitivity};
use o3::{
    buffer::pool,
    mem::{Lease, Return, lease},
};
use std::{convert::Infallible, fmt::NumBuffer, num::NonZero, ops::Index};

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
    source: &'a [u8],
    keys: &'a [K],
    args: &'a [A],
    pub(crate) length: Length,
}

pub(crate) trait Frame {
    fn sized(self, length: Length) -> Result<pool::Limit<pool::Span, ()>, request::Error>;
}

impl<const ID: u8> Frame for &Port<'_, '_, ID> {
    fn sized(self, length: Length) -> Result<pool::Limit<pool::Span, ()>, request::Error> {
        self.requests
            .bind(length)?
            .acquire()
            .ok_or(request::Error::NO_FRAME)
    }
}

impl<T: Return<Item = pool::Span>> Frame for Lease<T, lease::Open> {
    fn sized(self, length: Length) -> Result<pool::Limit<pool::Span, ()>, request::Error> {
        let (sink, frame) = self.into_parts();
        pool::Limit::try_from(frame, length.get(), ()).map_err(|(frame, (), error)| {
            sink.return_item(frame);
            request::Error::Capacity(error)
        })
    }
}

impl<K, A> Prepared<'_, K, A> {
    pub const fn wire_len(&self) -> NonZero<usize> {
        self.length.nonzero()
    }
}

impl<K: AsRef<[u8]>, A: request::Bulk> Prepared<'_, K, A> {
    pub(crate) fn write(
        self,
        frame: pool::Limit<pool::Span, ()>,
    ) -> Result<Complete, request::Error> {
        Self::encode(frame, self.source, self.keys, self.args)
    }

    pub(crate) fn issue<'app, 's: 'app, 'd: 's, T: AsRef<Port<'s, 'd, ID>>, O, const ID: u8>(
        call: &impl Invocation<Key = K, Argument = A>,
        target: T,
        frames: impl Frame,
        clock: impl deadline::Start<'d>,
    ) -> Command<'app, 's, 'd, T, O, ID> {
        let (source, keys, args) = (call.script(), call.keys(), call.arguments());
        let frame = match Length::eval(source, keys, args).and_then(|length| frames.sized(length)) {
            Ok(frame) => frame,
            Err(error) => return Command::rejected(target, error),
        };
        Command::new(target, Self::encode(frame, source, keys, args), clock)
    }

    fn encode(
        frame: pool::Limit<pool::Span, ()>,
        source: &[u8],
        keys: &[K],
        args: &[A],
    ) -> Result<Complete, request::Error> {
        let mut out = Writer::new(frame);
        let count = 3 + keys.len() + args.len();
        let mut wire = NumBuffer::new();
        let arity = keys.len().format_into(&mut wire).as_bytes();
        out.header(b'*', count, EVAL)?;
        out.bytes(source)?;
        out.bytes(arity)?;
        for key in keys {
            out.bytes(key.as_ref())?;
        }
        for arg in args {
            out.bulk(arg)?;
        }
        out.finish(Sensitivity::Plain, Ok(()))
    }
}
