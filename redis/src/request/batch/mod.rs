use crate::protocol::parser::frame::rows;
use crate::request::{
    self,
    batch::sealed::frame::{Frame, Path},
    encode::{Exact, Length, Target, Writer},
    sequence::{self, Output as _},
};
use cartel_core::frame::{Buffer, Sensitivity};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::pool;
use std::{marker::PhantomData, mem::MaybeUninit};

mod decimal;
mod part;
mod payload;
pub(crate) mod sealed;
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
pub trait Signature: Sized {
    type Output: rows::Column;
    type Scope;
    type PrefixScratch;
    const PREFIX_SCRATCH: Self::PrefixScratch;
    type Header<'a>;
    const BASE: Length;
    const SECRET: bool;
    type Path: Path<Self>;
    fn prefix<'a>(
        &self,
        len: Length,
        scratch: &'a mut Self::PrefixScratch,
    ) -> Result<(Length, Self::Header<'a>), request::Error>;
    fn write_prefix<W: Target>(
        out: &mut Writer<W>,
        header: &Self::Header<'_>,
    ) -> Result<(), W::Fault>;
}

#[doc(hidden)]
#[repr(transparent)]
pub struct Number<T>(pub(crate) T);

impl<W: Target, T: Decimal> Payload<W> for Number<T> {
    type Scratch = MaybeUninit<T::Buffer>;
    const SCRATCH: Self::Scratch = {
        assert!(size_of::<T::Buffer>() <= 24);
        MaybeUninit::uninit()
    };
    type Measured<'a> = &'a [u8];

    fn measure<'a>(
        &self,
        len: Length,
        buf: &'a mut Self::Scratch,
    ) -> Result<(Length, Self::Measured<'a>), request::Error> {
        let digits = self.0.format(buf);
        Ok((
            len.field(1 + usize::from(digits.len() >= 10), digits.len())?,
            digits,
        ))
    }

    fn write(self, out: &mut Writer<W>, digits: &&[u8]) -> Result<(), W::Fault> {
        let size = digits.len();
        let widths = b"0001020304050607080910111213141516171819202122232425262728293031"
            .as_chunks::<2>()
            .0;
        out.field(&widths[size & 31][usize::from(size < 10)..], digits)
    }
}

#[doc(hidden)]
#[repr(transparent)]
pub struct Bulks<'a, T, const W: usize, const EXACT: bool = false>(pub(crate) &'a [T]);

impl<T, const W: usize, const EXACT: bool> sequence::Spread for Bulks<'_, T, W, EXACT> {
    fn rows(&self) -> usize {
        self.0.len()
    }
}

impl<T: AsRef<[u8]>> Payload for Bulks<'_, T, 1> {
    type Scratch = ();
    const SCRATCH: Self::Scratch = ();
    type Measured<'a> = ();
    fn measure(&self, len: Length, _: &mut ()) -> Result<(Length, ()), request::Error> {
        Ok((
            self.0
                .iter()
                .try_fold(len, |len, value| len.put(value.as_ref()))?,
            (),
        ))
    }

    fn write(self, out: &mut Writer, _: &()) -> Result<(), request::Error> {
        self.0
            .iter()
            .try_for_each(|value| out.bytes(value.as_ref()))
    }
}

// SAFETY: Fixed projects the same immutable bytes in both passes.
unsafe impl<'a, T: sequence::Fixed<'a, W>, const W: usize> Part for Bulks<'_, T, W, true> {
    fn length(&self, len: Length) -> Result<Length, request::Error> {
        sequence::fields(self.0).try_fold(len, Length::put)
    }

    fn emit<S: Target>(self, out: &mut Writer<S>) -> Result<(), S::Fault> {
        sequence::fields(self.0).try_for_each(|value| out.bytes(value))
    }
}

#[doc(hidden)]
pub struct Word<const OP: usize, const SLOT: usize>;
pub(crate) trait Literal {
    const BYTES: &'static [u8];
    const OPTIONAL: bool;
}
// SAFETY: fixed words are counted in the generated base and optional words are counted here.
unsafe impl<const OP: usize, const SLOT: usize> Part for Word<OP, SLOT>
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
    fn emit<W: Target>(self, out: &mut Writer<W>) -> Result<(), W::Fault> {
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

impl<A, const OP: usize> Call<A, OP>
where
    Self: Signature,
{
    pub(crate) fn frame(self, frame: pool::Span) -> Result<NonEmpty<Buffer>, request::Error>
    where
        A: Payload,
    {
        let mut scratch = Self::SCRATCH;
        let (length, measured) =
            self.body::<pool::Limit<pool::Span, ()>>(Self::BASE, &mut scratch)?;
        let out = Writer::try_new(frame, length)?.out;
        <Self as Signature>::Path::encode(Frame::<_, _, false> {
            out,
            input: self,
            measured,
        })
    }
    fn body<'a, W: Target>(
        &self,
        base: Length,
        scratch: &'a mut <Self as Payload<W>>::Scratch,
    ) -> Result<(Length, <Self as Payload<W>>::Measured<'a>), request::Error>
    where
        A: Payload<W>,
    {
        let (base, header) = self.prefix(base, &mut scratch.0)?;
        let (len, fields) = self.0.measure(base, &mut scratch.1)?;
        Ok((len, (header, fields)))
    }
}

impl<W: Target, A: Payload<W>, const OP: usize> Payload<W> for Call<A, OP>
where
    Self: Signature,
{
    const SECRET: bool = <Self as Signature>::SECRET;
    type Scratch = (<Self as Signature>::PrefixScratch, A::Scratch);
    const SCRATCH: Self::Scratch = (<Self as Signature>::PREFIX_SCRATCH, A::SCRATCH);
    type Measured<'a> = (<Self as Signature>::Header<'a>, A::Measured<'a>);
    fn measure<'a>(
        &self,
        len: Length,
        scratch: &'a mut Self::Scratch,
    ) -> Result<(Length, Self::Measured<'a>), request::Error> {
        self.body::<W>(len.add(Self::BASE.get())?, scratch)
    }
    fn write(
        self,
        out: &mut Writer<W>,
        (header, fields): &Self::Measured<'_>,
    ) -> Result<(), W::Fault> {
        Self::write_prefix(out, header)?;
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
pub trait Program: Payload + Sized {
    type Shape: rows::Shape;
    const COUNT: usize;
    type Path: Path<Self>;
}

impl Program for () {
    type Shape = ();
    const COUNT: usize = 0;
    type Path = Exact;
}

impl<A: Payload, T: Program, const OP: usize> Program for (Call<A, OP>, T)
where
    Call<A, OP>: Signature<Scope = ()>,
    <<Call<A, OP> as Signature>::Path as Path<Call<A, OP>>>::And<T::Path>: Path<Self>,
{
    type Shape = (<Call<A, OP> as Signature>::Output, T::Shape);
    const COUNT: usize = T::COUNT + 1;
    type Path = <<Call<A, OP> as Signature>::Path as Path<Call<A, OP>>>::And<T::Path>;
}
