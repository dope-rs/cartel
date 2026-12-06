use std::{fmt, mem::MaybeUninit, num};

use cartel_core::frame::{Buffer, Sensitivity};
use dope::manifold::network::conn::egress::NonEmpty;
use dope::net::link::egress::Geometry;
use o3::buffer::{
    pool,
    write::{Sink as _, consume},
};

use crate::request::{
    self,
    batch::{self, Decimal, Part, Program},
    sequence::Items,
};

pub struct Encoder {
    frame: pool::Span,
}

pub struct Complete(NonEmpty<Buffer>);

pub(crate) const EXEC: &[u8; 14] = b"*1\r\n$4\r\nEXEC\r\n";
pub(crate) const EVAL: &[u8; 12] = b"\r\n$4\r\nEVAL\r\n";

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Length(num::NonZero<usize>);

#[doc(hidden)]
#[repr(transparent)]
pub struct Keyword<T>(pub(crate) T);

pub struct Writer {
    out: pool::Limit<pool::Span, ()>,
}

fn length_digits(value: usize) -> Result<usize, request::Error> {
    if value > i64::MAX as usize {
        return Err(request::Error::Length {
            actual: value,
            maximum: i64::MAX as usize,
        });
    }
    Ok(digits(value as u64))
}

pub(super) fn digits(value: u64) -> usize {
    value.checked_ilog10().unwrap_or(0) as usize + 1
}

impl Encoder {
    pub(crate) const fn new(frame: pool::Span) -> Self {
        Self { frame }
    }

    pub(crate) fn command<const N: usize>(
        self,
        args: &[&[u8]; N],
    ) -> Result<Complete, request::Error> {
        self.slices::<false, N>(args, [])
    }

    pub(crate) fn range<const N: usize>(
        self,
        verb: &[u8],
        suffix: &[&[u8]; N],
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Result<Complete, request::Error> {
        let mut head = MaybeUninit::uninit();
        let start = start.format(&mut head);
        let mut tail = MaybeUninit::uninit();
        let stop = stop.format(&mut tail);
        self.slices::<false, _>(&[verb, key, start, stop], suffix)
    }

    pub(crate) fn slices<'a, const SECRET: bool, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        tail: impl AsRef<[&'a [u8]]>,
    ) -> Result<Complete, request::Error> {
        let tail = tail.as_ref();
        let count = add_count(N, tail.len())?;
        let mut length = Length::array(count)?;
        for argument in prefix.iter().chain(tail) {
            length = length.bulk(argument.len())?;
        }
        let mut out = Writer::try_new(self.frame, length)?;
        let written = out.prefix(count, prefix.iter().chain(tail).copied());
        out.finish(batch::sensitivity(SECRET), written)
    }

    pub(crate) fn sequence<const P: usize, const W: usize>(
        self,
        prefix: &[&[u8]; P],
        declared: usize,
        items: impl Iterator<Item = [impl AsRef<[u8]>; W]> + Clone,
    ) -> Result<Complete, request::Error> {
        let count = sequence_count::<W>(P, declared)?;
        let mut length = Length::array(count)?;
        for value in prefix {
            length = length.bulk(value.len())?;
        }
        let rows = Items::<_, W, _>::new(declared, items);
        let mut out = Writer::try_new(self.frame, rows.length(length)?)?;
        out.prefix(count, prefix.iter().copied())?;
        let written = rows.write(&mut out);
        out.finish(Sensitivity::Plain, written)
    }

    pub(crate) fn scan<const N: usize>(
        self,
        prefix: &[&[u8]; N],
        cursor: u64,
        pattern: Option<&[u8]>,
        count: Option<num::NonZero<u64>>,
    ) -> Result<Complete, request::Error> {
        let mut wire = MaybeUninit::uninit();
        let cursor = cursor.format(&mut wire);
        let mut buf = MaybeUninit::uninit();
        let count = count.map(|value| value.format(&mut buf));
        match (pattern, count) {
            (None, None) => self.slices::<false, N>(prefix, [cursor]),
            (Some(pattern), None) => self.slices::<false, N>(prefix, [cursor, b"MATCH", pattern]),
            (None, Some(count)) => self.slices::<false, N>(prefix, [cursor, b"COUNT", count]),
            (Some(pattern), Some(count)) => {
                self.slices::<false, N>(prefix, [cursor, b"MATCH", pattern, b"COUNT", count])
            }
        }
    }

    pub(crate) fn set_ttl(
        self,
        key: &[u8],
        value: &[u8],
        unit: &[u8],
        ttl: num::NonZero<u64>,
    ) -> Result<Complete, request::Error> {
        let mut buffer = MaybeUninit::uninit();
        let ttl = ttl.format(&mut buffer);
        self.command(&[b"SET", key, value, unit, ttl])
    }

    pub(crate) fn float<const EXISTS: bool>(
        self,
        verb: &[u8],
        key: &[u8],
        value: f64,
        member: &[u8],
    ) -> Result<Complete, request::Error> {
        let mut buffer = MaybeUninit::uninit();
        let value = value.format(&mut buffer);
        if EXISTS {
            self.command(&[verb, key, b"XX", value, member])
        } else {
            self.command(&[verb, key, value, member])
        }
    }
}

impl Writer {
    pub(crate) const fn new(out: pool::Limit<pool::Span, ()>) -> Self {
        Self { out }
    }

    pub(crate) fn fixed(mut self, wire: &[u8]) -> Result<Complete, request::Error> {
        let written = self.extend(wire);
        self.finish(Sensitivity::Plain, written)
    }

    pub(crate) fn transaction<P: Program>(
        mut self,
        program: P,
        measured: P::Measured<'_>,
    ) -> Result<Complete, request::Error> {
        let written = program
            .write(&mut self, measured)
            .and_then(|()| self.extend(EXEC));
        self.finish(batch::sensitivity(P::SECRET), written)
    }

    pub(super) fn try_new(frame: pool::Span, length: Length) -> Result<Self, request::Error> {
        match pool::Limit::try_from(frame, length.get(), ()) {
            Ok(out) => Ok(Self::new(out)),
            Err((_, (), cause)) => Err(request::Error::Capacity(cause)),
        }
    }

    pub(crate) fn finish(
        self,
        kind: Sensitivity,
        written: Result<(), request::Error>,
    ) -> Result<Complete, request::Error> {
        let rest = self.out.remaining();
        let (span, ()) = self.out.into_parts();
        let frame = Buffer::new(span, kind);
        written?;
        if let Some(rest) = num::NonZero::new(rest) {
            return Err(request::Error::Incomplete { remaining: rest });
        }
        match NonEmpty::try_new(frame) {
            Ok(frame) => Ok(Complete(frame)),
            Err(rejected) => Err(request::Error::Egress(rejected.discard())),
        }
    }

    pub(super) fn extend(&mut self, bytes: &[u8]) -> Result<(), request::Error> {
        self.out.write_slice(bytes).map_err(request::Error::Write)
    }

    pub(crate) fn header<const N: usize>(
        &mut self,
        marker: u8,
        count: usize,
        end: &[u8; N],
    ) -> Result<(), request::Error> {
        let mut digits = fmt::NumBuffer::new();
        self.out
            .write_slices([&[marker], count.format_into(&mut digits).as_bytes(), end])
            .map_err(request::Error::Write)
    }

    pub(super) fn prefix<'a>(
        &mut self,
        count: usize,
        args: impl Iterator<Item = &'a [u8]>,
    ) -> Result<(), request::Error> {
        self.header(b'*', count, b"\r\n")?;
        self.bulks(args)
    }

    pub(super) fn bulks<'a>(
        &mut self,
        args: impl Iterator<Item = &'a [u8]>,
    ) -> Result<(), request::Error> {
        for arg in args {
            self.bytes(arg)?;
        }
        Ok(())
    }

    pub(crate) fn bytes(&mut self, value: &[u8]) -> Result<(), request::Error> {
        let mut digits = fmt::NumBuffer::new();
        let len = value.len().format_into(&mut digits).as_bytes();
        self.field(len, value)
    }

    pub(super) fn field(&mut self, len: &[u8], value: &[u8]) -> Result<(), request::Error> {
        self.out
            .write_slices([b"$", len, b"\r\n", value, b"\r\n"])
            .map_err(|cause| Self::bulk_error(cause, 3 + len.len(), value.len()))
    }

    fn bulk_error(cause: consume::Error, header: usize, body: usize) -> request::Error {
        let mut room = cause.into_parts().1;
        for chunk in [header, body, 2] {
            if let Err(error) = consume::Error::check(chunk, room) {
                return request::Error::Write(error);
            }
            room -= chunk;
        }
        request::Error::Write(cause)
    }

    pub(crate) fn bulk(
        &mut self,
        payload: &(impl request::Bulk + ?Sized),
    ) -> Result<(), request::Error> {
        let declared = payload.len();
        self.header(b'$', declared, b"\r\n")?;
        let mut actual = 0usize;
        for chunk in payload.chunks() {
            actual = actual.checked_add(chunk.len()).ok_or(request::Error::Add {
                left: actual,
                right: chunk.len(),
            })?;
            if actual > declared {
                return Err(request::Error::BulkLength { declared, actual });
            }
            self.extend(chunk)?;
        }
        if actual != declared {
            return Err(request::Error::BulkLength { declared, actual });
        }
        self.extend(b"\r\n")
    }
}

impl From<Complete> for NonEmpty<Buffer> {
    fn from(frame: Complete) -> Self {
        frame.0
    }
}

impl Length {
    pub(crate) const fn literal<const N: usize>(_: &[u8; N]) -> Self {
        Self::known::<N>()
    }

    pub(crate) const fn known<const N: usize>() -> Self {
        const {
            assert!(N > 0);
            Self(num::NonZero::<usize>::MIN.saturating_add(N - 1))
        }
    }

    pub(super) fn array(count: usize) -> Result<Self, request::Error> {
        let width = length_digits(count)?;
        Ok(Self(num::NonZero::<usize>::MIN.saturating_add(2 + width)))
    }

    pub(super) fn bulk(self, len: usize) -> Result<Self, request::Error> {
        let width = length_digits(len)?;
        self.add(5)?.add(width)?.add(len)
    }

    pub(super) fn add(self, amount: usize) -> Result<Self, request::Error> {
        self.0
            .checked_add(amount)
            .map(Self)
            .ok_or(request::Error::Add {
                left: self.get(),
                right: amount,
            })
    }

    pub(crate) const fn get(self) -> usize {
        self.0.get()
    }

    pub(crate) const fn nonzero(self) -> num::NonZero<usize> {
        self.0
    }

    pub fn wire_len(
        source: &[u8],
        keys: usize,
        key_lens: impl Iterator<Item = usize>,
        args: usize,
        arg_lens: impl Iterator<Item = usize>,
    ) -> Result<usize, request::Error> {
        Self::start(source, keys, args)?
            .lengths(keys, key_lens)?
            .lengths(args, arg_lens)
            .map(Self::get)
    }

    pub(crate) fn eval<K, A>(source: &[u8], keys: &[K], args: &[A]) -> Result<Self, request::Error>
    where
        K: AsRef<[u8]>,
        A: request::Bulk,
    {
        let mut length = Self::start(source, keys.len(), args.len())?;
        for key in keys {
            length = length.bulk(key.as_ref().len())?;
        }
        for arg in args {
            length = length.bulk(arg.len())?;
        }
        Ok(length)
    }

    fn start(source: &[u8], keys: usize, args: usize) -> Result<Self, request::Error> {
        Self::array(eval_count(keys, args)?)?
            .add(EVAL.len() - 2)?
            .bulk(source.len())?
            .bulk(digits(keys as u64))
    }

    fn lengths(
        mut self,
        declared: usize,
        sizes: impl Iterator<Item = usize>,
    ) -> Result<Self, request::Error> {
        let mut actual = 0;
        for size in sizes {
            actual = next_item(declared, actual)?;
            self = self.bulk(size)?;
        }
        check_items(declared, actual)?;
        Ok(self)
    }
}

impl<T: AsRef<[u8]>> Part for Keyword<T> {
    fn length(&self, len: Length) -> Result<Length, request::Error> {
        let bytes = self.0.as_ref().len();
        let width = digits(bytes as u64);
        match len.0.checked_add(5 + width + bytes) {
            Some(total) => Ok(Length(total)),
            None => len.add(5)?.add(width)?.add(bytes),
        }
    }

    fn emit(&self, out: &mut Writer) -> Result<(), request::Error> {
        let value = self.0.as_ref();
        if value.len() < 10 {
            let header = [b'$', b'0' + value.len() as u8, b'\r', b'\n'];
            out.out
                .write_slices([&header, value, b"\r\n"])
                .map_err(|cause| Writer::bulk_error(cause, header.len(), value.len()))
        } else {
            out.bytes(value)
        }
    }
}

fn eval_count(keys: usize, args: usize) -> Result<usize, request::Error> {
    let variable = add_count(keys, args)?;
    add_count(3, variable)
}

pub(crate) fn sequence_count<const WIDTH: usize>(
    base: usize,
    items: usize,
) -> Result<usize, request::Error> {
    let count = items.checked_mul(WIDTH).ok_or(request::Error::Mul {
        left: items,
        right: WIDTH,
    })?;
    add_count(base, count)
}

fn add_count(base: usize, len: usize) -> Result<usize, request::Error> {
    base.checked_add(len).ok_or(request::Error::Add {
        left: base,
        right: len,
    })
}

pub(super) fn next_item(declared: usize, actual: usize) -> Result<usize, request::Error> {
    let actual = add_count(actual, 1)?;
    if actual > declared {
        return Err(request::Error::Items { declared, actual });
    }
    Ok(actual)
}

pub(super) fn check_items(declared: usize, actual: usize) -> Result<(), request::Error> {
    if actual != declared {
        return Err(request::Error::Items { declared, actual });
    }
    Ok(())
}

const _: () = assert!(usize::BITS <= u64::BITS);
const _: () = assert!(std::mem::size_of::<Length>() == std::mem::size_of::<usize>());
const _: () = assert!(std::mem::size_of::<Writer>() == 3 * std::mem::size_of::<usize>());
const _: () = assert!(
    std::mem::size_of::<Complete>()
        == std::mem::size_of::<Buffer>() + std::mem::size_of::<Geometry>()
);
const _: () = assert!(std::mem::size_of::<Option<Complete>>() == std::mem::size_of::<Complete>());
