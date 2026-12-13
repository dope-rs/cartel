use core::fmt::NumBuffer;

use crate::request::{
    self,
    batch::{Bulks, Fields, Meter, Word},
    encode::Writer,
    sequence::Output as _,
};
use o3::buffer::write::measured::{Fixed, Literal};

pub trait Payload: Sized {
    const SECRET: bool = false;
    type Scratch;
    const SCRATCH: Self::Scratch;
    type Ready<'a>;
    fn prepare<'a>(
        self,
        meter: &mut impl Meter,
        scratch: &'a mut Self::Scratch,
    ) -> Result<Self::Ready<'a>, request::Error>;
    fn write(out: &mut Writer, ready: Self::Ready<'_>) -> Result<(), request::Error>;
}

impl Payload for bool {
    type Scratch = ();
    const SCRATCH: Self::Scratch = ();
    type Ready<'a> = &'a [u8; 7];

    fn prepare<'a>(
        self,
        meter: &mut impl Meter,
        _: &'a mut (),
    ) -> Result<Self::Ready<'a>, request::Error> {
        if let Some(len) = meter.length() {
            *len = len.add(7)?;
        }
        Ok(if self { b"$1\r\n1\r\n" } else { b"$1\r\n0\r\n" })
    }

    fn write(out: &mut Writer, bit: Self::Ready<'_>) -> Result<(), request::Error> {
        out.extend(bit)
    }
}

impl Payload for () {
    type Scratch = ();
    const SCRATCH: Self::Scratch = ();
    type Ready<'a> = ();

    fn prepare(self, _: &mut impl Meter, _: &mut ()) -> Result<(), request::Error> {
        Ok(())
    }

    fn write(_: &mut Writer, (): ()) -> Result<(), request::Error> {
        Ok(())
    }
}

impl<'r, T: AsRef<[u8]>> Payload for Bulks<'r, T, 1> {
    type Scratch = ();
    const SCRATCH: Self::Scratch = ();
    type Ready<'a> = Fields<&'r [T]>;

    fn prepare<'a>(
        self,
        meter: &mut impl Meter,
        _: &'a mut (),
    ) -> Result<Self::Ready<'a>, request::Error> {
        if let Some(len) = meter.length() {
            for value in self.0 {
                *len = len.put(value.as_ref())?;
            }
        }
        Ok(Fields::new(self.0))
    }

    fn write(out: &mut Writer, rows: Self::Ready<'_>) -> Result<(), request::Error> {
        for value in rows.0 {
            out.bytes(value.as_ref())?;
        }
        Ok(())
    }
}

impl<'r, 'b, 'v> Payload for Bulks<'r, (&'b [u8], &'v [u8]), 2> {
    type Scratch = ();
    const SCRATCH: Self::Scratch = ();
    type Ready<'a> = Fields<&'r [(&'b [u8], &'v [u8])]>;

    fn prepare<'a>(
        self,
        meter: &mut impl Meter,
        _: &'a mut (),
    ) -> Result<Self::Ready<'a>, request::Error> {
        if let Some(len) = meter.length() {
            for &(key, value) in self.0 {
                *len = len.put(key)?.put(value)?;
            }
        }
        Ok(Fields::new(self.0))
    }

    fn write(out: &mut Writer, rows: Self::Ready<'_>) -> Result<(), request::Error> {
        for &(key, value) in rows.0 {
            out.bytes(key)?;
            out.bytes(value)?;
        }
        Ok(())
    }
}

impl<const OP: usize, const SLOT: usize, const OPTIONAL: bool> Payload for Word<OP, SLOT, OPTIONAL>
where
    Self: Literal,
{
    type Scratch = ();
    const SCRATCH: Self::Scratch = ();
    type Ready<'a> = Fixed<Self>;

    fn prepare(self, meter: &mut impl Meter, _: &mut ()) -> Result<Fixed<Self>, request::Error> {
        if OPTIONAL && let Some(len) = meter.length() {
            *len = len.add(Self::BYTES.len())?;
        }
        Ok(Fixed::VALUE)
    }

    fn write(out: &mut Writer, _: Fixed<Self>) -> Result<(), request::Error> {
        out.extend(Self::BYTES)
    }
}

impl<'b> Payload for &'b [u8] {
    type Scratch = NumBuffer<usize>;
    const SCRATCH: Self::Scratch = NumBuffer::new();
    type Ready<'a> = Fields<(&'a [u8], &'b [u8])>;

    fn prepare<'a>(
        self,
        meter: &mut impl Meter,
        slot: &'a mut Self::Scratch,
    ) -> Result<Self::Ready<'a>, request::Error> {
        let digits = self.len().format_into(slot).as_bytes();
        if let Some(len) = meter.length() {
            *len = len.field(digits.len(), self.len())?;
        }
        Ok(Fields::new((digits, self)))
    }

    fn write(out: &mut Writer, field: Self::Ready<'_>) -> Result<(), request::Error> {
        let (digits, value) = field.0;
        out.field(digits, value)
    }
}

impl<A: Payload> Payload for Option<A> {
    type Scratch = A::Scratch;
    const SCRATCH: Self::Scratch = A::SCRATCH;
    type Ready<'a> = Option<A::Ready<'a>>;

    fn prepare<'a>(
        self,
        meter: &mut impl Meter,
        scratch: &'a mut Self::Scratch,
    ) -> Result<Self::Ready<'a>, request::Error> {
        match self {
            Some(value) => Ok(Some(value.prepare(meter, scratch)?)),
            None => Ok(None),
        }
    }

    fn write(out: &mut Writer, ready: Self::Ready<'_>) -> Result<(), request::Error> {
        if let Some(value) = ready {
            A::write(out, value)?;
        }
        Ok(())
    }
}

impl<H: Payload, T: Payload> Payload for (H, T) {
    const SECRET: bool = H::SECRET || T::SECRET;
    type Scratch = (H::Scratch, T::Scratch);
    const SCRATCH: Self::Scratch = (H::SCRATCH, T::SCRATCH);
    type Ready<'a> = (H::Ready<'a>, T::Ready<'a>);

    fn prepare<'a>(
        self,
        meter: &mut impl Meter,
        scratch: &'a mut Self::Scratch,
    ) -> Result<Self::Ready<'a>, request::Error> {
        Ok((
            self.0.prepare(meter, &mut scratch.0)?,
            self.1.prepare(meter, &mut scratch.1)?,
        ))
    }

    fn write(out: &mut Writer, (head, tail): Self::Ready<'_>) -> Result<(), request::Error> {
        H::write(out, head)?;
        T::write(out, tail)
    }
}
