use crate::request::{
    self,
    batch::sealed::frame::Path,
    encode::{Exact, Length, Writer},
    sequence,
};
use crate::{Buffer, protocol::parser::frame::rows};
use cartel_core::frame::Sensitivity;
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::{pool, write::measured};
use std::{marker::PhantomData, mem::MaybeUninit};

mod decimal;
mod payload;
pub(crate) mod sealed;
pub(super) use decimal::Decimal;
pub(super) use payload::Payload;

pub trait Meter {
    fn length(&mut self) -> Option<&mut Length>;
}

impl Meter for Length {
    fn length(&mut self) -> Option<&mut Length> {
        Some(self)
    }
}

impl Meter for Exact {
    fn length(&mut self) -> Option<&mut Length> {
        None
    }
}

pub struct Style;

impl measured::Format for Style {
    const PREFIX: u8 = b'$';
    const END: [u8; 2] = *b"\r\n";
}

type Fields<T> = measured::Fields<Style, T>;

#[repr(transparent)]
pub struct Plan<P, F, const N: usize>(pub(crate) P, PhantomData<fn() -> F>);

impl<P: Program, F: rows::Rows<P::Shape>, const N: usize> Plan<P, F, N> {
    #[doc(hidden)]
    pub const fn new(program: P) -> Self {
        const { assert!(N == <P::Shape as rows::Shape>::COUNT) };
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
    type Path;
    fn prefix<'a>(
        &self,
        meter: &mut impl Meter,
        scratch: &'a mut Self::PrefixScratch,
    ) -> Result<Self::Header<'a>, request::Error>;
    fn write_prefix(out: &mut Writer, header: Self::Header<'_>) -> Result<(), request::Error>;
}

#[doc(hidden)]
#[repr(transparent)]
pub struct Number<T>(pub(crate) T);

impl<T: Decimal> Payload for Number<T> {
    type Scratch = MaybeUninit<T::Buffer>;
    const SCRATCH: Self::Scratch = {
        assert!(size_of::<T::Buffer>() <= 24);
        MaybeUninit::uninit()
    };
    type Ready<'a> = Fields<(&'a [u8], &'a [u8])>;

    fn prepare<'a>(
        self,
        meter: &mut impl Meter,
        buf: &'a mut Self::Scratch,
    ) -> Result<Self::Ready<'a>, request::Error> {
        let digits = self.0.format(buf);
        let size = digits.len();
        let widths = b"0001020304050607080910111213141516171819202122232425262728293031"
            .as_chunks::<2>()
            .0;
        let width = &widths[size & 31][usize::from(size < 10)..];
        if let Some(len) = meter.length() {
            *len = len.field(width.len(), size)?;
        }
        Ok(Fields::new((width, digits)))
    }

    fn write(out: &mut Writer, field: Self::Ready<'_>) -> Result<(), request::Error> {
        let (width, digits) = field.0;
        out.field(width, digits)
    }
}

#[doc(hidden)]
#[repr(transparent)]
pub struct Bulks<'a, T, const W: usize>(pub(crate) &'a [T]);

impl<T, const W: usize> sequence::Spread for Bulks<'_, T, W> {
    fn rows(&self) -> usize {
        self.0.len()
    }
}

#[doc(hidden)]
pub struct Word<const OP: usize, const SLOT: usize, const OPTIONAL: bool = false>;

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
        <Self as Signature>::Path: Path<Self>,
    {
        let mut scratch = Self::SCRATCH;
        let mut meter = <Self as Signature>::Path::meter(Self::BASE);
        let ready = self.body(&mut meter, &mut scratch)?;
        <Self as Signature>::Path::direct(frame, meter, ready)
    }

    fn body<'a>(
        self,
        meter: &mut impl Meter,
        scratch: &'a mut <Self as Payload>::Scratch,
    ) -> Result<<Self as Payload>::Ready<'a>, request::Error>
    where
        A: Payload,
    {
        let header = self.prefix(meter, &mut scratch.0)?;
        let fields = self.0.prepare(meter, &mut scratch.1)?;
        Ok(measured::Group((header, fields)))
    }
}

impl<A: Payload, const OP: usize> Payload for Call<A, OP>
where
    Self: Signature,
{
    const SECRET: bool = <Self as Signature>::SECRET;
    type Scratch = (<Self as Signature>::PrefixScratch, A::Scratch);
    const SCRATCH: Self::Scratch = (<Self as Signature>::PREFIX_SCRATCH, A::SCRATCH);
    type Ready<'a> = measured::Group<(<Self as Signature>::Header<'a>, A::Ready<'a>)>;

    fn prepare<'a>(
        self,
        meter: &mut impl Meter,
        scratch: &'a mut Self::Scratch,
    ) -> Result<Self::Ready<'a>, request::Error> {
        if let Some(len) = meter.length() {
            *len = len.add(Self::BASE.get())?;
        }
        self.body(meter, scratch)
    }

    fn write(out: &mut Writer, ready: Self::Ready<'_>) -> Result<(), request::Error> {
        let (header, fields) = ready.0;
        Self::write_prefix(out, header)?;
        A::write(out, fields)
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
    type Path: Path<Self>;
}

impl Program for () {
    type Shape = ();
    type Path = Exact;
}

impl<A: Payload, T: Program, const OP: usize> Program for (Call<A, OP>, T)
where
    Call<A, OP>: Signature<Scope = ()>,
    <Call<A, OP> as Signature>::Path: Path<Call<A, OP>>,
    <<Call<A, OP> as Signature>::Path as Path<Call<A, OP>>>::And<T::Path>: Path<Self>,
{
    type Shape = (<Call<A, OP> as Signature>::Output, T::Shape);
    type Path = <<Call<A, OP> as Signature>::Path as Path<Call<A, OP>>>::And<T::Path>;
}
