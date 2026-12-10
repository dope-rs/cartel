use std::{convert::Infallible, fmt, mem::MaybeUninit, num};

use cartel_core::frame::{Buffer, Sensitivity};
use dope::manifold::network::conn::egress::NonEmpty;
use dope::net::link::egress::Geometry;
use o3::buffer::{
    pool,
    write::{self, Init as _, Sink, consume},
};

use crate::request::{
    self,
    batch::{self, Decimal, Payload},
    sequence::{Counted, Items, Output},
};

pub struct Encoder {
    frame: pool::Span,
}

pub(crate) const EXEC: &[u8; 14] = b"*1\r\n$4\r\nEXEC\r\n";
pub(crate) const EVAL: &[u8; 12] = b"\r\n$4\r\nEVAL\r\n";

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Length(num::NonZero<usize>);

pub trait Target: Sink {
    type Fault;
    fn fault(
        cause: Self::Error,
        widen: impl FnOnce(consume::Error) -> consume::Error,
    ) -> Self::Fault;
}
impl Target for write::raw::Cursor<'_> {
    type Fault = Infallible;
    fn fault(cause: Infallible, _: impl FnOnce(consume::Error) -> consume::Error) -> Infallible {
        cause
    }
}
impl Target for Limit {
    type Fault = request::Error;
    fn fault(
        cause: Self::Error,
        widen: impl FnOnce(consume::Error) -> consume::Error,
    ) -> request::Error {
        request::Error::Write(widen(cause))
    }
}

type Limit = pool::Limit<pool::Span, ()>;
pub struct Checked;
pub struct Exact;

pub struct Writer<W = Limit> {
    pub(super) out: W,
}

struct Slices<'a, 'h, const N: usize> {
    prefix: &'a [&'a [u8]; N],
    tail: &'a [&'a [u8]],
    count: &'h [u8],
    length: Length,
}

// SAFETY: measurement and output use the same immutable fields and count.
unsafe impl<const N: usize> write::raw::Bounded for Slices<'_, '_, N> {
    fn limit(&self) -> usize {
        self.length.get()
    }

    fn write<D: Sink>(&self, out: &mut D) -> Result<(), D::Error> {
        out.write_framed(b"*", self.count, b"\r\n")?;
        let mut digits = fmt::NumBuffer::new();
        self.prefix.iter().chain(self.tail).try_for_each(|value| {
            write_field(out, value.len().format_into(&mut digits).as_bytes(), value)
        })
    }
}

fn check_length(value: usize) -> Result<(), request::Error> {
    if value > i64::MAX as usize {
        return Err(request::Error::Length {
            actual: value,
            maximum: i64::MAX as usize,
        });
    }
    Ok(())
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
    ) -> Result<NonEmpty<Buffer>, request::Error> {
        self.slices::<false, N>(args, &[])
    }

    pub(crate) fn range<const N: usize>(
        self,
        verb: &[u8],
        suffix: &[&[u8]; N],
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Result<NonEmpty<Buffer>, request::Error> {
        let mut head = MaybeUninit::uninit();
        let start = start.format(&mut head);
        let mut tail = MaybeUninit::uninit();
        let stop = stop.format(&mut tail);
        self.slices::<false, _>(&[verb, key, start, stop], suffix)
    }

    pub(crate) fn slices<const SECRET: bool, const N: usize>(
        mut self,
        prefix: &[&[u8]; N],
        tail: &[&[u8]],
    ) -> Result<NonEmpty<Buffer>, request::Error> {
        let mut digits = fmt::NumBuffer::new();
        let (base, count) = Length::array(add_count(N, tail.len())?, &mut digits)?;
        let length = prefix.iter().copied().try_fold(base, Length::put)?;
        let length = tail.iter().copied().try_fold(length, Length::put)?;
        self.frame
            .bounded(Slices {
                prefix,
                tail,
                count,
                length,
            })
            .map_err(request::Error::Capacity)?;
        publish(Buffer::new(self.frame, batch::sensitivity(SECRET)))
    }

    pub(crate) fn sequence<const P: usize, const W: usize>(
        self,
        prefix: &[&[u8]; P],
        declared: usize,
        items: impl Iterator<Item = [impl AsRef<[u8]>; W]> + Clone,
    ) -> Result<NonEmpty<Buffer>, request::Error> {
        let rows = Items::<_, W, _>::new(declared, items);
        let mut digits = fmt::NumBuffer::new();
        let (base, count) = Length::array(sequence_count::<W>(P, declared)?, &mut digits)?;
        let prefix = batch::Bulks::<_, 1>(prefix);
        let length = rows.measure(prefix.measure(base, &mut ())?.0, &mut ())?.0;
        let mut out = Writer::try_new(self.frame, length)?;
        let written = out
            .header_bytes::<false, _>(b'*', count, b"\r\n")
            .and_then(|()| prefix.write(&mut out, &()))
            .and_then(|()| rows.write(&mut out, &()));
        out.finish(Sensitivity::Plain, written)
    }

    pub(crate) fn scan<const N: usize>(
        self,
        prefix: &[&[u8]; N],
        cursor: u64,
        pattern: Option<&[u8]>,
        count: Option<num::NonZero<u64>>,
    ) -> Result<NonEmpty<Buffer>, request::Error> {
        let mut wire = MaybeUninit::uninit();
        let cursor = cursor.format(&mut wire);
        let mut buf = MaybeUninit::uninit();
        let count = count.map(|value| value.format(&mut buf));
        match (pattern, count) {
            (None, None) => self.slices::<false, N>(prefix, &[cursor]),
            (Some(pattern), None) => self.slices::<false, N>(prefix, &[cursor, b"MATCH", pattern]),
            (None, Some(count)) => self.slices::<false, N>(prefix, &[cursor, b"COUNT", count]),
            (Some(pattern), Some(count)) => {
                self.slices::<false, N>(prefix, &[cursor, b"MATCH", pattern, b"COUNT", count])
            }
        }
    }

    pub(crate) fn set_ttl(
        self,
        key: &[u8],
        value: &[u8],
        unit: &[u8],
        ttl: num::NonZero<u64>,
    ) -> Result<NonEmpty<Buffer>, request::Error> {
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
    ) -> Result<NonEmpty<Buffer>, request::Error> {
        let mut buffer = MaybeUninit::uninit();
        let value = value.format(&mut buffer);
        let tail = [b"XX".as_slice(), value, member];
        self.slices::<false, 2>(&[verb, key], &tail[usize::from(!EXISTS)..])
    }
}

fn write_field<W: Sink>(out: &mut W, len: &[u8], value: &[u8]) -> Result<(), W::Error> {
    if let &[digit] = len {
        out.write_slices([&[b'$', digit, b'\r', b'\n'], value, b"\r\n"])
    } else {
        out.write_slices([b"$", len, b"\r\n", value, b"\r\n"])
    }
}

impl Writer {
    pub(crate) const fn new(out: Limit) -> Self {
        Self { out }
    }

    pub(super) fn try_new(frame: pool::Span, length: Length) -> Result<Self, request::Error> {
        pool::Limit::try_from(frame, length.get(), ())
            .map(Self::new)
            .map_err(|rejected| request::Error::Capacity(rejected.2))
    }

    pub(crate) fn finish(
        self,
        kind: Sensitivity,
        written: Result<(), request::Error>,
    ) -> Result<NonEmpty<Buffer>, request::Error> {
        let rest = self.out.remaining();
        let (span, ()) = self.out.into_parts();
        let frame = Buffer::new(span, kind);
        written?;
        if let Some(rest) = num::NonZero::new(rest) {
            return Err(request::Error::Incomplete { remaining: rest });
        }
        publish(frame)
    }

    pub(crate) fn joined<const N: usize>(
        &mut self,
        parts: [&[u8]; N],
    ) -> Result<(), request::Error> {
        let len = parts
            .iter()
            .try_fold(0, |len, part| add_count(len, part.len()))?;
        self.header_bytes::<false, _>(
            b'$',
            len.format_into(&mut fmt::NumBuffer::new()).as_bytes(),
            b"\r\n",
        )?;
        for part in parts {
            self.extend(part)?;
        }
        self.extend(b"\r\n")
    }

    pub(crate) fn bulk(
        &mut self,
        payload: &(impl request::Bulk + ?Sized),
    ) -> Result<(), request::Error> {
        let declared = payload.len();
        let mut digits = fmt::NumBuffer::new();
        self.header_bytes::<false, _>(b'$', declared.format_into(&mut digits).as_bytes(), b"\r\n")?;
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

impl<W: Target> Writer<W> {
    pub(super) fn emit<const TX: bool, P: Payload<W>>(
        &mut self,
        input: P,
        measured: &P::Measured<'_>,
    ) -> Result<(), W::Fault> {
        input.write(self, measured)?;
        if TX {
            self.extend(EXEC)?;
        }
        Ok(())
    }

    pub(crate) fn extend(&mut self, bytes: &[u8]) -> Result<(), W::Fault> {
        self.out
            .write_slice(bytes)
            .map_err(|cause| W::fault(cause, |cause| cause))
    }

    pub(crate) fn header_bytes<const SPLIT: bool, const N: usize>(
        &mut self,
        marker: u8,
        digits: &[u8],
        end: &[u8; N],
    ) -> Result<(), W::Fault> {
        const { assert!(!SPLIT || N >= 2) };
        self.out
            .write_framed(&[marker], digits, end)
            .map_err(|cause| {
                W::fault(cause, |cause| {
                    if SPLIT {
                        cause.shortfall([3 + digits.len(), N - 2])
                    } else {
                        cause
                    }
                })
            })
    }

    pub(crate) fn bytes(&mut self, value: &[u8]) -> Result<(), W::Fault> {
        self.field(
            value
                .len()
                .format_into(&mut fmt::NumBuffer::new())
                .as_bytes(),
            value,
        )
    }

    pub(super) fn field(&mut self, len: &[u8], value: &[u8]) -> Result<(), W::Fault> {
        write_field(&mut self.out, len, value).map_err(|cause| {
            W::fault(cause, |cause| {
                cause.shortfall([3 + len.len(), value.len(), 2])
            })
        })
    }
}

pub(super) fn publish(frame: Buffer) -> Result<NonEmpty<Buffer>, request::Error> {
    NonEmpty::try_new(frame).map_err(|rejected| request::Error::Egress(rejected.discard()))
}

impl Length {
    pub(crate) const fn known<const N: usize>() -> Self {
        const {
            assert!(N > 0);
            Self(num::NonZero::<usize>::MIN.saturating_add(N - 1))
        }
    }

    fn array_width(width: usize) -> Self {
        Self(num::NonZero::<usize>::MIN.saturating_add(2 + width))
    }

    fn array(
        count: usize,
        scratch: &mut fmt::NumBuffer<usize>,
    ) -> Result<(Self, &[u8]), request::Error> {
        check_length(count)?;
        let digits = count.format_into(scratch).as_bytes();
        Ok((Self::array_width(digits.len()), digits))
    }

    pub(crate) fn add_array(
        self,
        count: usize,
        scratch: &mut fmt::NumBuffer<usize>,
    ) -> Result<(Self, &[u8]), request::Error> {
        let (length, digits) = Self::array(count, scratch)?;
        Ok((self.add(length.get())?, digits))
    }

    pub(super) fn field(self, width: usize, bytes: usize) -> Result<Self, request::Error> {
        match self.0.checked_add(5 + width + bytes) {
            Some(total) => Ok(Self(total)),
            None => self.add(5)?.add(width)?.add(bytes),
        }
    }

    pub(crate) fn bulk(self, len: usize) -> Result<Self, request::Error> {
        check_length(len)?;
        self.field(digits(len as u64), len)
    }

    pub(crate) fn add(self, amount: usize) -> Result<Self, request::Error> {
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
        let (length, _) = Self::script(source, keys, args)?;
        let length = Counted::new(keys, key_lens).try_fold(length, |len, key| len.bulk(key?))?;
        Counted::new(args, arg_lens)
            .try_fold(length, |len, arg| len.bulk(arg?))
            .map(Self::get)
    }

    pub(crate) fn script(
        source: &[u8],
        keys: usize,
        args: usize,
    ) -> Result<(Self, num::NonZero<usize>), request::Error> {
        let count = Self::known::<3>().add(add_count(keys, args)?)?.nonzero();
        check_length(count.get())?;
        let width = digits(keys as u64);
        let header = Self::array_width(digits(count.get() as u64));
        let fixed = header
            .0
            .saturating_add(EVAL.len() - 2 + 6 + width + usize::from(width >= 10));
        Ok((Self(fixed).put(source)?, count))
    }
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

pub(super) fn add_count(base: usize, len: usize) -> Result<usize, request::Error> {
    base.checked_add(len).ok_or(request::Error::Add {
        left: base,
        right: len,
    })
}

const _: () = assert!(usize::BITS <= u64::BITS);
const _: () = assert!(std::mem::size_of::<Length>() == std::mem::size_of::<usize>());
const _: () = assert!(std::mem::size_of::<Writer>() == 3 * std::mem::size_of::<usize>());
const _: () = assert!(
    std::mem::size_of::<NonEmpty<Buffer>>()
        == std::mem::size_of::<Buffer>() + std::mem::size_of::<Geometry>()
);
const _: () = assert!(
    std::mem::size_of::<Option<NonEmpty<Buffer>>>() == std::mem::size_of::<NonEmpty<Buffer>>()
);
