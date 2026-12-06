use crate::protocol::parser::frame::rows;
use crate::request::{
    self,
    encode::{Complete, Length, Writer},
    sequence,
};
use cartel_core::frame::Sensitivity;
use o3::buffer::pool;
use std::{fmt::NumBuffer, marker::PhantomData, mem::MaybeUninit};

mod decimal;
mod part;
mod payload;
pub(super) use decimal::Decimal;
pub(super) use part::Part;
pub(super) use payload::Payload;

#[repr(transparent)]
pub struct Plan<P, F, const N: usize>(pub(crate) P, PhantomData<fn() -> F>);

impl<P: Program, F, const N: usize> Plan<P, F, N> {
    #[doc(hidden)]
    pub const fn new(program: P) -> Self {
        const { assert!(N == P::COUNT) };
        Self(program, PhantomData)
    }
}

#[doc(hidden)]
pub trait Signature {
    type Output: rows::Column;
    type Arity: Count;
    const PREFIX: (&'static [u8], Length);
    const SECRET: bool;
    fn arity(&self) -> Result<Self::Arity, request::Error>;
}

#[doc(hidden)]
pub trait Count: Copy {
    fn dynamic(self) -> Option<usize>;
}
impl Count for () {
    fn dynamic(self) -> Option<usize> {
        None
    }
}
impl Count for usize {
    fn dynamic(self) -> Option<usize> {
        Some(self)
    }
}

#[doc(hidden)]
#[repr(transparent)]
pub struct Number<T>(pub(crate) T);

impl<T: Decimal> Payload for Number<T> {
    type Scratch = MaybeUninit<T::Buffer>;
    const SCRATCH: Self::Scratch = {
        assert!(size_of::<T::Buffer>() <= u8::MAX as usize);
        MaybeUninit::uninit()
    };
    type Measured<'a> = &'a [u8];

    fn measure<'a>(
        &self,
        len: Length,
        buf: &'a mut Self::Scratch,
    ) -> Result<(Length, Self::Measured<'a>), request::Error> {
        let digits = self.0.format(buf);
        Ok((len.bulk(digits.len())?, digits))
    }

    fn write(self, out: &mut Writer, digits: Self::Measured<'_>) -> Result<(), request::Error> {
        let mut buf = NumBuffer::new();
        let width = (digits.len() as u8).format_into(&mut buf);
        out.field(width.as_bytes(), digits)
    }
}

pub(crate) trait Eligible {}

#[doc(hidden)]
#[repr(transparent)]
pub struct Bulks<'a, T, const W: usize>(pub(crate) &'a [T]);

impl<T, const W: usize> sequence::Spread for Bulks<'_, T, W> {
    fn rows(&self) -> usize {
        self.0.len()
    }
}

impl<T: AsRef<[u8]>> Part for Bulks<'_, T, 1> {
    fn length(&self, len: Length) -> Result<Length, request::Error> {
        self.0
            .iter()
            .try_fold(len, |len, value| len.bulk(value.as_ref().len()))
    }

    fn emit(&self, out: &mut Writer) -> Result<(), request::Error> {
        out.bulks(self.0.iter().map(AsRef::as_ref))
    }
}

impl<K: AsRef<[u8]>, V: AsRef<[u8]>> Part for Bulks<'_, (K, V), 2> {
    fn length(&self, mut len: Length) -> Result<Length, request::Error> {
        for (key, value) in self.0 {
            sequence::Output::row(&mut len, (key, value))?;
        }
        Ok(len)
    }

    fn emit(&self, out: &mut Writer) -> Result<(), request::Error> {
        for (key, value) in self.0 {
            sequence::Output::row(out, (key, value))?;
        }
        Ok(())
    }
}

#[doc(hidden)]
pub struct Word<const OP: usize, const SLOT: usize>;
pub(crate) trait Literal {
    const BYTES: &'static [u8];
    const OPTIONAL: bool;
}
impl<const OP: usize, const SLOT: usize> Part for Word<OP, SLOT>
where
    Self: Literal,
{
    fn length(&self, len: Length) -> Result<Length, request::Error> {
        if Self::OPTIONAL {
            len.add(Self::BYTES.len())
        } else {
            Ok(len)
        }
    }
    fn emit(&self, out: &mut Writer) -> Result<(), request::Error> {
        out.extend(Self::BYTES)
    }
}

#[repr(transparent)]
pub struct Call<A, const OP: usize>(pub(crate) A);

impl<A, const OP: usize> Call<A, OP> {
    pub(crate) const fn new(args: A) -> Self {
        Self(args)
    }
}

impl<A: Payload, const OP: usize> Call<A, OP>
where
    Self: Signature,
{
    pub(crate) fn frame(self, frame: pool::Span) -> Result<Complete, request::Error> {
        let mut scratch = A::SCRATCH;
        let (length, measured) = self.body(Self::PREFIX.1, &mut scratch)?;
        let mut writer = Writer::try_new(frame, length)?;
        let written = self.write(&mut writer, measured);
        writer.finish(sensitivity(Self::SECRET), written)
    }
    fn body<'a>(
        &self,
        base: Length,
        scratch: &'a mut A::Scratch,
    ) -> Result<(Length, <Self as Payload>::Measured<'a>), request::Error> {
        let arity = self.arity()?;
        let base = match arity.dynamic() {
            Some(count) => base.add(Length::array(count)?.get())?,
            None => base,
        };
        let (len, fields) = self.0.measure(base, scratch)?;
        Ok((len, (arity, fields)))
    }
}

impl<A: Payload, const OP: usize> Payload for Call<A, OP>
where
    Self: Signature,
{
    type Scratch = A::Scratch;
    const SCRATCH: Self::Scratch = A::SCRATCH;
    type Measured<'a> = (<Self as Signature>::Arity, A::Measured<'a>);
    fn measure<'a>(
        &self,
        len: Length,
        scratch: &'a mut Self::Scratch,
    ) -> Result<(Length, Self::Measured<'a>), request::Error> {
        self.body(len.add(Self::PREFIX.1.get())?, scratch)
    }
    fn write(
        self,
        out: &mut Writer,
        (arity, fields): Self::Measured<'_>,
    ) -> Result<(), request::Error> {
        if let Some(count) = arity.dynamic() {
            out.header(b'*', count, b"\r\n")?;
        }
        out.extend(Self::PREFIX.0)?;
        self.0.write(out, fields)
    }
}

pub(super) const fn sensitivity(secret: bool) -> Sensitivity {
    if secret {
        Sensitivity::Secret
    } else {
        Sensitivity::Plain
    }
}

#[doc(hidden)]
pub trait Program: Payload {
    type Shape: rows::Shape;
    const COUNT: usize;
    const SECRET: bool;
}

impl Program for () {
    type Shape = ();
    const COUNT: usize = 0;
    const SECRET: bool = false;
}

impl<A: Payload, T: Program, const OP: usize> Program for (Call<A, OP>, T)
where
    Call<A, OP>: Signature + Eligible,
{
    type Shape = (<Call<A, OP> as Signature>::Output, T::Shape);
    const COUNT: usize = T::COUNT + 1;
    const SECRET: bool = <Call<A, OP> as Signature>::SECRET || T::SECRET;
}
