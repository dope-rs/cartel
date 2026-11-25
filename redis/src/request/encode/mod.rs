use std::{mem::ManuallyDrop, num};

use cartel_core::frame::{Buffer, Sensitivity};
use dope::manifold::network::connection::egress::NonEmpty;
use dope::net::link::egress::Geometry;
use o3::buffer::pool;

use crate::request;

pub struct Encoder {
    frame: pool::Span,
}

pub struct Complete(NonEmpty<Buffer>);

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Length(num::NonZero<usize>);

pub struct Writer {
    out: ManuallyDrop<pool::Limit<pool::Span, Sensitivity>>,
}

#[derive(Clone, Copy)]
struct Number(u64);

pub(crate) trait Arguments {
    const WIDTH: num::NonZero<usize>;

    fn values(&self) -> impl Iterator<Item = &[u8]>;
}

impl<K: AsRef<[u8]>> Arguments for [K; 1] {
    const WIDTH: num::NonZero<usize> = num::NonZero::<usize>::MIN;

    fn values(&self) -> impl Iterator<Item = &[u8]> {
        let [value] = self;
        [value.as_ref()].into_iter()
    }
}

impl<K: AsRef<[u8]>, V: AsRef<[u8]>> Arguments for (K, V) {
    const WIDTH: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(1);

    fn values(&self) -> impl Iterator<Item = &[u8]> {
        [self.0.as_ref(), self.1.as_ref()].into_iter()
    }
}

impl Number {
    fn new(value: usize) -> Result<Self, request::Error> {
        if value > i64::MAX as usize {
            return Err(request::Error::Length {
                actual: value,
                maximum: i64::MAX as usize,
            });
        }
        Ok(Self(value as u64))
    }

    #[inline]
    fn digits(self) -> usize {
        self.0.checked_ilog10().unwrap_or(0) as usize + 1
    }
}

impl Encoder {
    pub(crate) const fn new(frame: pool::Span) -> Self {
        Self { frame }
    }

    pub(crate) fn command<const N: usize>(
        self,
        args: &[&[u8]; N],
    ) -> Result<Complete, request::Error> {
        self.encode(args, [], Sensitivity::Plain)
    }

    pub(crate) fn secret<'a, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        tail: impl AsRef<[&'a [u8]]>,
    ) -> Result<Complete, request::Error> {
        self.encode(prefix, tail, Sensitivity::Secret)
    }

    pub(crate) fn slices<'a, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        tail: impl AsRef<[&'a [u8]]>,
    ) -> Result<Complete, request::Error> {
        self.encode(prefix, tail, Sensitivity::Plain)
    }

    pub(crate) fn range<const N: usize>(
        self,
        verb: &[u8],
        suffix: &[&[u8]; N],
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Result<Complete, request::Error> {
        let mut head = core::fmt::NumBuffer::new();
        let start = start.format_into(&mut head).as_bytes();
        let mut tail = core::fmt::NumBuffer::new();
        let stop = stop.format_into(&mut tail).as_bytes();
        self.slices(&[verb, key, start, stop], suffix)
    }

    fn encode<'a, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        tail: impl AsRef<[&'a [u8]]>,
        kind: Sensitivity,
    ) -> Result<Complete, request::Error> {
        let tail = tail.as_ref();
        let count = add_count(N, tail.len())?;
        let mut length = Length::array(count)?;
        for argument in prefix.iter().chain(tail) {
            length = length.bulk(argument.len())?;
        }
        let mut out = self.admit(length, kind)?;
        out.array(count)?;
        for argument in prefix.iter().chain(tail) {
            out.bulk(*argument)?;
        }
        out.finish()
    }

    pub(crate) fn sequence<I, const P: usize>(
        self,
        prefix: &[&[u8]; P],
        declared: usize,
        items: I,
    ) -> Result<Complete, request::Error>
    where
        I: Iterator + Clone,
        I::Item: Arguments,
    {
        let count = add_group_count(P, declared, I::Item::WIDTH)?;
        let mut length = Length::array(count)?;
        for value in prefix {
            length = length.bulk(value.len())?;
        }
        let mut actual = 0;
        for item in items.clone() {
            actual = next_item(declared, actual)?;
            for value in item.values() {
                length = length.bulk(value.len())?;
            }
        }
        check_items(declared, actual)?;
        let mut out = self.admit(length, Sensitivity::Plain)?;
        out.array(count)?;
        for value in prefix {
            out.bulk(*value)?;
        }
        let mut actual = 0;
        for item in items {
            actual = next_item(declared, actual)?;
            for value in item.values() {
                out.bulk(value)?;
            }
        }
        check_items(declared, actual)?;
        out.finish()
    }

    pub(crate) fn admit(
        self,
        length: Length,
        kind: Sensitivity,
    ) -> Result<Writer, request::Error> {
        let out = pool::Limit::try_from(self.frame, length.get(), kind)
            .map_err(|(_, _, cause)| request::Error::Capacity(cause))?;
        Ok(Writer::new(out))
    }
}

impl Writer {
    pub(crate) const fn new(out: pool::Limit<pool::Span, Sensitivity>) -> Self {
        Self { out: ManuallyDrop::new(out) }
    }

    pub(crate) fn finish(self) -> Result<Complete, request::Error> {
        let mut this = ManuallyDrop::new(self);
        let remaining = this.out.remaining();
        // SAFETY: consuming finish suppresses Writer Drop and takes its sole live owner once.
        let (span, kind) = unsafe { ManuallyDrop::take(&mut this.out) }.into_parts();
        let frame = Buffer::new(span, kind);
        if let Some(remaining) = num::NonZero::new(remaining) {
            return Err(request::Error::Incomplete { remaining });
        }
        match NonEmpty::try_new(frame) {
            Ok(frame) => Ok(Complete(frame)),
            Err(rejected) => Err(request::Error::Egress(rejected.discard())),
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        // SAFETY: only finish consumes out, and it suppresses this destructor.
        let (span, kind) = unsafe { ManuallyDrop::take(&mut self.out) }.into_parts();
        drop(Buffer::new(span, kind));
    }
}

impl From<Complete> for NonEmpty<Buffer> {
    fn from(frame: Complete) -> Self {
        frame.0
    }
}

impl Length {
    #[inline]
    fn array(count: usize) -> Result<Self, request::Error> {
        let count = Number::new(count)?;
        Ok(Self(
            num::NonZero::<usize>::MIN.saturating_add(2 + count.digits()),
        ))
    }

    #[inline(always)]
    fn bulk(self, len: usize) -> Result<Self, request::Error> {
        let length = Number::new(len)?;
        self.add(5)?.add(length.digits())?.add(len)
    }

    fn add(self, amount: usize) -> Result<Self, request::Error> {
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
}

impl Writer {
    #[inline]
    fn extend(&mut self, bytes: &[u8]) -> Result<(), request::Error> {
        self.out.try_extend(bytes).map_err(request::Error::Write)
    }

    fn bulk(&mut self, payload: &(impl request::Bulk + ?Sized)) -> Result<(), request::Error> {
        let declared = payload.len();
        let mut header = [0; 23];
        self.extend(format_header_into(&mut header, b'$', declared as u64))?;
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

    #[inline]
    fn array(&mut self, count: usize) -> Result<(), request::Error> {
        let mut header = [0; 23];
        self.extend(format_header_into(&mut header, b'*', count as u64))
    }
}

#[inline]
fn format_header_into(buffer: &mut [u8; 23], marker: u8, value: u64) -> &[u8] {
    let [_, digits @ .., cr, lf] = buffer;
    *cr = b'\r';
    *lf = b'\n';
    let size = cartel_core::raw::write_digits(digits, value).len() + 3;
    // Digits occupy 1..=20 bytes before the initialized CRLF in this 23-byte buffer.
    unsafe {
        let start = buffer.as_mut_ptr().add(23 - size);
        start.write(marker);
        std::slice::from_raw_parts(start, size)
    }
}

pub(crate) fn format_float(buffer: &mut ryu::Buffer, value: f64) -> &[u8] {
    if value == 0.0 {
        return b"0";
    }
    if value.is_nan() {
        return b"nan";
    }
    if value.is_infinite() {
        return if value > 0.0 { b"inf" } else { b"-inf" };
    }
    buffer.format_finite(value).as_bytes()
}

fn add_count(base: usize, len: usize) -> Result<usize, request::Error> {
    base.checked_add(len).ok_or(request::Error::Add {
        left: base,
        right: len,
    })
}

fn add_group_count(
    base: usize,
    len: usize,
    width: num::NonZero<usize>,
) -> Result<usize, request::Error> {
    let count = len.checked_mul(width.get()).ok_or(request::Error::Mul {
        left: len,
        right: width.get(),
    })?;
    add_count(base, count)
}

fn next_item(declared: usize, actual: usize) -> Result<usize, request::Error> {
    let actual = add_count(actual, 1)?;
    if actual > declared {
        return Err(request::Error::Items { declared, actual });
    }
    Ok(actual)
}

fn check_items(declared: usize, actual: usize) -> Result<(), request::Error> {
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

pub(crate) mod write;
