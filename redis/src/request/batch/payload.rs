use std::fmt::NumBuffer;

use crate::request::{
    self,
    batch::Part,
    encode::{Length, Target, Writer},
};
use o3::buffer::pool;

pub trait Payload<W: Target = pool::Limit<pool::Span, ()>> {
    const SECRET: bool = false;
    type Scratch;
    const SCRATCH: Self::Scratch;
    type Measured<'a>;
    fn measure<'a>(
        &self,
        len: Length,
        scratch: &'a mut Self::Scratch,
    ) -> Result<(Length, Self::Measured<'a>), request::Error>;
    fn write(self, out: &mut Writer<W>, measured: &Self::Measured<'_>) -> Result<(), W::Fault>;
}

impl<W: Target, T: Part> Payload<W> for T {
    type Scratch = ();
    const SCRATCH: Self::Scratch = ();
    type Measured<'a> = ();
    fn measure(&self, len: Length, _: &mut ()) -> Result<(Length, ()), request::Error> {
        Ok((self.length(len)?, ()))
    }
    fn write(self, out: &mut Writer<W>, _: &()) -> Result<(), W::Fault> {
        self.emit(out)
    }
}

impl<W: Target> Payload<W> for &[u8] {
    type Scratch = NumBuffer<usize>;
    const SCRATCH: Self::Scratch = NumBuffer::new();
    type Measured<'a> = &'a [u8];

    fn measure<'a>(
        &self,
        len: Length,
        slot: &'a mut Self::Scratch,
    ) -> Result<(Length, Self::Measured<'a>), request::Error> {
        let size = self.len();
        let digits = size.format_into(slot).as_bytes();
        Ok((len.field(digits.len(), size)?, digits))
    }

    fn write(self, out: &mut Writer<W>, digits: &&[u8]) -> Result<(), W::Fault> {
        out.field(digits, self)
    }
}

impl<W: Target, A: Payload<W>> Payload<W> for Option<A>
where
    for<'a> A::Measured<'a>: Default,
{
    type Scratch = A::Scratch;
    const SCRATCH: Self::Scratch = A::SCRATCH;
    type Measured<'a> = A::Measured<'a>;
    fn measure<'a>(
        &self,
        len: Length,
        scratch: &'a mut Self::Scratch,
    ) -> Result<(Length, Self::Measured<'a>), request::Error> {
        match self {
            Some(value) => value.measure(len, scratch),
            None => Ok((len, Default::default())),
        }
    }
    fn write(self, out: &mut Writer<W>, measured: &Self::Measured<'_>) -> Result<(), W::Fault> {
        if let Some(value) = self {
            value.write(out, measured)?;
        }
        Ok(())
    }
}

impl<W: Target, H: Payload<W>, T: Payload<W>> Payload<W> for (H, T) {
    const SECRET: bool = H::SECRET || T::SECRET;
    type Scratch = (H::Scratch, T::Scratch);
    const SCRATCH: Self::Scratch = (H::SCRATCH, T::SCRATCH);
    type Measured<'a> = (H::Measured<'a>, T::Measured<'a>);
    fn measure<'a>(
        &self,
        len: Length,
        scratch: &'a mut Self::Scratch,
    ) -> Result<(Length, Self::Measured<'a>), request::Error> {
        let (len, head) = self.0.measure(len, &mut scratch.0)?;
        let (len, tail) = self.1.measure(len, &mut scratch.1)?;
        Ok((len, (head, tail)))
    }
    fn write(self, out: &mut Writer<W>, (head, tail): &Self::Measured<'_>) -> Result<(), W::Fault> {
        self.0.write(out, head)?;
        self.1.write(out, tail)
    }
}
