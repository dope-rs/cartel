use std::{fmt, mem::ManuallyDrop, num, slice};

use cartel_core::frame::{Buffer, Sensitivity};
use dope::manifold::network::conn::egress::NonEmpty;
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
        let mut head = fmt::NumBuffer::new();
        let start = start.format_into(&mut head).as_bytes();
        let mut tail = fmt::NumBuffer::new();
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

    pub(crate) fn sequence<const P: usize, const W: usize>(
        self,
        prefix: &[&[u8]; P],
        declared: usize,
        items: impl Iterator<Item = [impl AsRef<[u8]>; W]> + Clone,
    ) -> Result<Complete, request::Error> {
        let count = declared.checked_mul(W).ok_or(request::Error::Mul {
            left: declared,
            right: W,
        })?;
        let count = add_count(P, count)?;
        let mut length = Length::array(count)?;
        for value in prefix {
            length = length.bulk(value.len())?;
        }
        let mut actual = 0;
        for item in items.clone() {
            actual = next_item(declared, actual)?;
            for value in item.each_ref().map(AsRef::<[u8]>::as_ref) {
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
            for value in item.each_ref().map(AsRef::<[u8]>::as_ref) {
                out.bulk(value)?;
            }
        }
        check_items(declared, actual)?;
        out.finish()
    }

    pub(crate) fn admit(self, length: Length, kind: Sensitivity) -> Result<Writer, request::Error> {
        let out = pool::Limit::try_from(self.frame, length.get(), kind)
            .map_err(|(_, _, cause)| request::Error::Capacity(cause))?;
        Ok(Writer::new(out))
    }

    pub(crate) fn scan<const N: usize>(
        self,
        prefix: &[&[u8]; N],
        cursor: u64,
        pattern: Option<&[u8]>,
        count: Option<num::NonZero<u64>>,
    ) -> Result<Complete, request::Error> {
        let mut wire = fmt::NumBuffer::new();
        let cursor = cursor.format_into(&mut wire).as_bytes();
        let mut buf = fmt::NumBuffer::new();
        let count = count.map(|value| value.get().format_into(&mut buf).as_bytes());
        match (pattern, count) {
            (None, None) => self.slices(prefix, [cursor]),
            (Some(pattern), None) => self.slices(prefix, [cursor, b"MATCH", pattern]),
            (None, Some(count)) => self.slices(prefix, [cursor, b"COUNT", count]),
            (Some(pattern), Some(count)) => {
                self.slices(prefix, [cursor, b"MATCH", pattern, b"COUNT", count])
            }
        }
    }

    pub(crate) fn auth(self, password: &[u8]) -> Result<Complete, request::Error> {
        self.secret(&[b"AUTH", password], [])
    }

    pub(crate) fn auth_user(
        self,
        username: &[u8],
        password: &[u8],
    ) -> Result<Complete, request::Error> {
        self.secret(&[b"AUTH", username, password], [])
    }

    pub(crate) fn select(self, database: u32) -> Result<Complete, request::Error> {
        let mut buffer = fmt::NumBuffer::new();
        let database = database.format_into(&mut buffer).as_bytes();
        self.command(&[b"SELECT", database])
    }

    pub(crate) fn set_name(self, name: &[u8]) -> Result<Complete, request::Error> {
        self.command(&[b"CLIENT", b"SETNAME", name])
    }

    pub(crate) fn set_ttl(
        self,
        key: &[u8],
        value: &[u8],
        unit: &[u8],
        ttl: u64,
    ) -> Result<Complete, request::Error> {
        let mut buffer = fmt::NumBuffer::new();
        let ttl = ttl.format_into(&mut buffer).as_bytes();
        self.command(&[b"SET", key, value, unit, ttl])
    }

    pub(crate) fn float<const EXISTS: bool>(
        self,
        verb: &[u8],
        key: &[u8],
        value: f64,
        member: &[u8],
    ) -> Result<Complete, request::Error> {
        let mut buffer = ryu::Buffer::new();
        let value: &[u8] = if value == 0.0 {
            b"0"
        } else if value.is_nan() {
            b"nan"
        } else if value.is_infinite() {
            if value > 0.0 { b"inf" } else { b"-inf" }
        } else {
            buffer.format_finite(value).as_bytes()
        };
        if EXISTS {
            self.command(&[verb, key, b"XX", value, member])
        } else {
            self.command(&[verb, key, value, member])
        }
    }
}

impl Writer {
    pub(crate) const fn new(out: pool::Limit<pool::Span, Sensitivity>) -> Self {
        Self {
            out: ManuallyDrop::new(out),
        }
    }

    pub(crate) fn finish(self) -> Result<Complete, request::Error> {
        let mut this = ManuallyDrop::new(self);
        let rest = this.out.remaining();
        // SAFETY: consuming finish suppresses Writer Drop and takes its sole live owner once.
        let (span, kind) = unsafe { ManuallyDrop::take(&mut this.out) }.into_parts();
        let frame = Buffer::new(span, kind);
        if let Some(rest) = num::NonZero::new(rest) {
            return Err(request::Error::Incomplete { remaining: rest });
        }
        match NonEmpty::try_new(frame) {
            Ok(frame) => Ok(Complete(frame)),
            Err(rejected) => Err(request::Error::Egress(rejected.discard())),
        }
    }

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

    fn array(&mut self, count: usize) -> Result<(), request::Error> {
        let mut header = [0; 23];
        self.extend(format_header_into(&mut header, b'*', count as u64))
    }

    pub(crate) fn eval<K, A>(
        mut self,
        source: &[u8],
        keys: &[K],
        args: &[A],
    ) -> Result<Complete, request::Error>
    where
        K: AsRef<[u8]>,
        A: request::Bulk,
    {
        let count = eval_count(keys.len(), args.len())?;
        let mut wire = fmt::NumBuffer::new();
        let arity = (keys.len() as u64).format_into(&mut wire).as_bytes();
        self.array(count)?;
        self.bulk(b"EVAL")?;
        self.bulk(source)?;
        self.bulk(arity)?;
        for key in keys {
            self.bulk(key.as_ref())?;
        }
        for arg in args {
            self.bulk(arg)?;
        }
        self.finish()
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
    fn array(count: usize) -> Result<Self, request::Error> {
        let count = Number::new(count)?;
        Ok(Self(
            num::NonZero::<usize>::MIN.saturating_add(2 + count.digits()),
        ))
    }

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

    pub(crate) fn eval<K, A>(
        source: &[u8],
        keys: &[K],
        args: &[A],
    ) -> Result<Self, request::Error>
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
            .bulk(b"EVAL".len())?
            .bulk(source.len())?
            .bulk(Number(keys as u64).digits())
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

fn format_header_into(buffer: &mut [u8; 23], marker: u8, value: u64) -> &[u8] {
    let [_, digits @ .., cr, lf] = buffer;
    *cr = b'\r';
    *lf = b'\n';
    let size = cartel_core::raw::write_digits(digits, value).len() + 3;
    // SAFETY: write_digits yields 1..=20 bytes before the initialized CRLF and leaves one marker byte.
    unsafe {
        let start = buffer.as_mut_ptr().add(23 - size);
        start.write(marker);
        slice::from_raw_parts(start, size)
    }
}

fn eval_count(keys: usize, args: usize) -> Result<usize, request::Error> {
    let variable = add_count(keys, args)?;
    add_count(3, variable)
}

fn add_count(base: usize, len: usize) -> Result<usize, request::Error> {
    base.checked_add(len).ok_or(request::Error::Add {
        left: base,
        right: len,
    })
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
