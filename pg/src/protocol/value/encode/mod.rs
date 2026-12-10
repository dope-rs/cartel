use crate::{
    Range,
    expr::input,
    protocol::{
        encode,
        value::{EMPTY, INCLUDED, UNBOUNDED},
    },
    schema::{TypedQuery, desc, sealed::Sealed},
};
use o3::buffer::write::{Sink as _, consume};
use std::ops::Bound;

mod literal;
pub(crate) mod sealed;
pub(super) use literal::Literal;

fn write_range<T: Param, const FITS: bool>(
    out: &mut encode::Writer<'_, FITS>,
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

fn write_with_len<const FITS: bool>(
    out: &mut encode::Writer<'_, FITS>,
    payload: &[u8],
) -> Result<(), encode::Error> {
    let len = payload.len();
    out.write_slices([&(len as u32).to_be_bytes(), payload])
        .map_err(|error| wire_length(len).err().unwrap_or(error))
}

pub(crate) fn jsonb_payload<const FITS: bool>(
    out: &mut encode::Writer<'_, FITS>,
    value: &str,
) -> Result<(), encode::Error> {
    let len = value.len() + 1;
    out.write_slices([&wire_length(len)?.to_be_bytes(), &[0x01], value.as_bytes()])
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

    fn payload<const FITS: bool>(
        &self,
        out: &mut encode::Writer<'_, FITS>,
    ) -> Result<(), encode::Error>;
}

cartel_gen::pg_scalars!();

/// A text parameter with a checked byte-length ceiling.
#[derive(Clone, Copy, Debug)]
pub struct Text<T, const MAX: usize>(T);

impl<'a, const MAX: usize> Text<&'a str, MAX> {
    pub fn try_new(value: &'a str) -> Result<Self, consume::Error> {
        consume::Error::check(value.len(), MAX)?;
        Ok(Self(value))
    }
}

impl<const MAX: usize> Sealed for Text<&str, MAX> {}

impl<const MAX: usize> input::Input for Text<&str, MAX> {
    type Base = str;
    type Null = ();
}

impl<const MAX: usize> Param for Text<&str, MAX> {
    const OID: u32 = desc::TEXT;
    const MAX_WIRE: usize = MAX.saturating_add(4);

    fn payload<const FITS: bool>(
        &self,
        out: &mut encode::Writer<'_, FITS>,
    ) -> Result<(), encode::Error> {
        write_with_len(out, self.0.as_bytes())
    }
}

impl<const OID: u32, B: AsRef<[u8]>> Param for crate::Binary<OID, B> {
    const OID: u32 = OID;

    fn payload<const FITS: bool>(
        &self,
        out: &mut encode::Writer<'_, FITS>,
    ) -> Result<(), encode::Error> {
        write_with_len(out, self.0.as_ref())
    }
}

impl<T: Param + ?Sized> Param for &T {
    const OID: u32 = T::OID;
    const MAX_WIRE: usize = T::MAX_WIRE;
    const FORMAT: u16 = T::FORMAT;
    const SQL_CAST: &'static str = T::SQL_CAST;
    fn payload<const FITS: bool>(
        &self,
        out: &mut encode::Writer<'_, FITS>,
    ) -> Result<(), encode::Error> {
        T::payload(self, out)
    }
}

impl<T: Param> Param for Option<T> {
    const OID: u32 = T::OID;
    const FORMAT: u16 = T::FORMAT;
    const SQL_CAST: &'static str = T::SQL_CAST;
    fn payload<const FITS: bool>(
        &self,
        out: &mut encode::Writer<'_, FITS>,
    ) -> Result<(), encode::Error> {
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

    fn payload<const FITS: bool>(
        &self,
        out: &mut encode::Writer<'_, FITS>,
    ) -> Result<(), encode::Error> {
        let actual = self.len();
        let count =
            i32::try_from(actual).map_err(|_width| encode::Error::ArrayElements { actual })?;
        let mut head = out.header()?;
        let mut values = encode::Writer::<FITS>(head.spare());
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
