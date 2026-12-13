use crate::{
    Range,
    expr::input,
    protocol::{
        encode,
        value::{EMPTY, INCLUDED, UNBOUNDED},
    },
    schema::{TypedQuery, desc, sealed::Sealed},
};
use o3::buffer::{
    bytes::bounded::Value,
    pool::pattern,
    write::{Sink as _, consume},
};
use std::{marker::PhantomData, ops::Bound};

mod literal;
pub(crate) mod sealed;
pub(super) use literal::Literal;

fn write_range<T: Param>(
    out: &mut encode::Writer<'_>,
    range: &Range<T>,
) -> Result<(), encode::Error> {
    let Range::Bounds(lower, upper) = range else {
        return out.write_slice(&[0, 0, 0, 1, EMPTY]);
    };
    let bound = |value| match value {
        Bound::Included(value) => (INCLUDED, Some(value)),
        Bound::Excluded(value) => (0, Some(value)),
        Bound::Unbounded => (UNBOUNDED, None),
    };
    let (lo, lower) = bound(lower.as_ref());
    let (hi, upper) = bound(upper.as_ref());
    let length = 1 + (4 + size_of::<T>()) * (lower.is_some() as usize + upper.is_some() as usize);
    out.write_slices([&(length as i32).to_be_bytes(), &[lo | hi << 1]])?;
    for value in [lower, upper].into_iter().flatten() {
        value.payload(out)?;
    }
    Ok(())
}

fn wire_length(value: usize) -> Result<i32, encode::Error> {
    i32::try_from(value).map_err(|_width| encode::Error::ValueLength { actual: value })
}

fn write_sized(out: &mut encode::Writer<'_>, payload: &[u8]) -> Result<(), encode::Error> {
    let len = payload.len();
    out.write_slices([&(len as u32).to_be_bytes(), payload])
        .map_err(|error| wire_length(len).err().unwrap_or(error))
}

pub(crate) fn write_jsonb(out: &mut encode::Writer<'_>, value: &str) -> Result<(), encode::Error> {
    let len = value.len() + 1;
    out.write_slices([&wire_length(len)?.to_be_bytes(), &[0x01], value.as_bytes()])
}

pub struct Payload<P: ?Sized>(PhantomData<P>);
pub struct Values<A>(PhantomData<A>);

impl<P: Param + ?Sized> pattern::Bound for Payload<P> {
    const MAX: usize = P::MAX_WIRE;
}

impl<A: sealed::Sealed> pattern::Bound for Values<A> {
    const MAX: usize = A::MAX_WIRE;
}

pub trait Parameters<Q: ?Sized> {
    type Values<'a>: Arguments
    where
        Self: 'a;

    fn bind(params: &Self) -> Self::Values<'_>;
}

impl<Q: ?Sized> Parameters<Q> for () {
    type Values<'a> = ();

    fn bind(params: &Self) -> Self::Values<'_> {
        *params
    }
}

/// A statically ordered borrow of supported parameter values.
pub trait Arguments: sealed::Sealed {}

impl<T: sealed::Sealed> Arguments for T {}

pub(crate) fn bind<Q: TypedQuery>(params: &Q::Params<'_>) -> impl Arguments {
    <Q::Params<'_> as Parameters<Q>>::bind(params)
}

/// One supported parameter's static wire type and length-prefixed payload.
#[doc(hidden)]
pub trait Param: Sealed {
    const OID: u32;
    const MAX_WIRE: usize = usize::MAX;
    const FORMAT: u16 = 1;
    const SQL_CAST: &'static str = "";

    fn bounded(&self, _: pattern::Field<'_, '_, Payload<Self>>) {
        const { assert!(Self::MAX_WIRE == usize::MAX) };
        unreachable!("unbounded")
    }

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error>;
}

cartel_gen::pg_scalars!();

/// A text parameter with a checked byte-length ceiling.
#[derive(Clone, Copy, Debug)]
pub struct Text<T, const MAX: usize>(Value<T, MAX>)
where
    Value<T, MAX>: Copy;

impl<'a, const MAX: usize> Text<&'a [u8], MAX> {
    pub fn try_new(value: &'a str) -> Result<Self, consume::Error> {
        Ok(Self(Value::try_from(value.as_bytes())?))
    }

    pub fn try_binary(value: &'a [u8]) -> Result<Self, consume::Error> {
        Ok(Self(Value::try_from(value)?))
    }
}

impl<const MAX: usize> Sealed for Text<&[u8], MAX> {}

impl<const MAX: usize> input::Input for Text<&[u8], MAX> {
    type Base = str;
    type Null = ();
}

impl<const MAX: usize> Param for Text<&[u8], MAX> {
    const OID: u32 = desc::TEXT;
    const MAX_WIRE: usize = MAX.saturating_add(4);

    fn bounded(&self, field: pattern::Field<'_, '_, Payload<Self>>) {
        field.write(self.0);
    }

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        write_sized(out, self.0.as_slice())
    }
}

impl<const OID: u32, B: AsRef<[u8]>> Param for crate::Binary<OID, B> {
    const OID: u32 = OID;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        write_sized(out, self.0.as_ref())
    }
}

impl<T: Param + ?Sized> Param for &T {
    const OID: u32 = T::OID;
    const MAX_WIRE: usize = T::MAX_WIRE;

    fn bounded(&self, field: pattern::Field<'_, '_, Payload<Self>>) {
        T::bounded(self, field.narrow());
    }

    const FORMAT: u16 = T::FORMAT;
    const SQL_CAST: &'static str = T::SQL_CAST;
    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        T::payload(self, out)
    }
}

impl<T: Param> Param for Option<T> {
    const OID: u32 = T::OID;
    const FORMAT: u16 = T::FORMAT;
    const SQL_CAST: &'static str = T::SQL_CAST;
    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        match self {
            Some(value) => value.payload(out),
            None => out.write_slice(&(-1i32).to_be_bytes()),
        }
    }
}

pub(crate) trait Element: Param {
    const ARRAY_OID: u32;
}

impl Element for &str {
    const ARRAY_OID: u32 = desc::TEXT_ARRAY;
}

impl<T: Element> Param for [T] {
    const OID: u32 = T::ARRAY_OID;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        let actual = self.len();
        let count =
            i32::try_from(actual).map_err(|_width| encode::Error::ArrayElements { actual })?;
        let mut head = out.header()?;
        let mut values = encode::Writer::new(head.spare());
        let result = (|| {
            values.write_words(&[
                1i32.to_be_bytes(),
                0i32.to_be_bytes(),
                T::OID.to_be_bytes(),
                count.to_be_bytes(),
                1i32.to_be_bytes(),
            ])?;
            for value in self {
                value.payload(&mut values)?;
            }
            Ok(())
        })();
        let (_, len) = values.complete::<0, _>(result)?;
        head.commit(len);
        Ok(())
    }
}
