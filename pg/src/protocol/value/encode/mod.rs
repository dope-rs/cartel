use crate::{
    protocol::encode,
    schema::{TypedQuery, desc, sealed::Sealed},
};
use o3::buffer::write::{Sink as _, SpareExt as _, edit::Edit};

pub(crate) mod sealed;

fn wire_length(value: usize) -> Result<i32, encode::Error> {
    const MAXIMUM: usize = i32::MAX as usize;
    if value > MAXIMUM {
        Err(encode::Error::ValueLength { actual: value })
    } else {
        Ok(value as i32)
    }
}

fn count32(value: usize) -> Result<i32, encode::Error> {
    const MAXIMUM: usize = i32::MAX as usize;
    if value > MAXIMUM {
        Err(encode::Error::ArrayElements { actual: value })
    } else {
        Ok(value as i32)
    }
}

fn write_with_len(out: &mut encode::Writer<'_>, payload: &[u8]) -> Result<(), encode::Error> {
    out.write_slices([&wire_length(payload.len())?.to_be_bytes(), payload])
}

fn jsonb_payload(out: &mut encode::Writer<'_>, value: &str) -> Result<(), encode::Error> {
    let len = value.len() + 1;
    out.write_slices([&wire_length(len)?.to_be_bytes(), &[0x01], value.as_bytes()])
}

pub trait Parameters<Q: ?Sized> {
    fn bind(params: &Self) -> impl Arguments;
}

impl<Q: ?Sized> Parameters<Q> for () {
    fn bind(params: &Self) -> impl Arguments {
        *params
    }
}

/// A statically ordered borrow of supported parameter values.
pub trait Arguments: sealed::Sealed {}

impl<T: sealed::Sealed> Arguments for T {}

pub(crate) fn bind<Q: TypedQuery>(params: &Q::Params<'_>) -> impl Arguments {
    admitted::<Q, _>(<Q::Params<'_> as Parameters<Q>>::bind(params))
}

fn admitted<Q: TypedQuery, A: Arguments>(values: A) -> A {
    const {
        match sealed::count::<A>(Q::PARAM_OIDS.len()) {
            Ok(value) => value,
            Err(_) => panic!("parameters"),
        }
    }
    values
}

/// One supported parameter's static wire type and length-prefixed payload.
#[doc(hidden)]
pub trait Param: Sealed {
    const OID: u32;
    const FORMAT: u16 = 1;
    const SQL_CAST: &'static str = "";

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error>;
}

impl Param for bool {
    const OID: u32 = desc::BOOL;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        write_with_len(out, &[*self as u8])
    }
}

cartel_gen::pg_scalars!(Param);

impl Param for str {
    const OID: u32 = desc::TEXT;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        write_with_len(out, self.as_bytes())
    }
}

impl Param for [u8] {
    const OID: u32 = desc::BYTEA;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        write_with_len(out, self)
    }
}

impl Param for String {
    const OID: u32 = desc::TEXT;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        self.as_str().payload(out)
    }
}

impl<S: AsRef<[u8]>> Param for crate::Text<S>
where
    Self: Sealed,
{
    const OID: u32 = desc::TEXT;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        self.as_ref().payload(out)
    }
}

impl<S: AsRef<[u8]>> Param for crate::Jsonb<S>
where
    Self: Sealed,
{
    const OID: u32 = desc::JSONB;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        jsonb_payload(out, self.as_ref())
    }
}

impl<S: AsRef<[u8]>> Param for crate::Ltree<S>
where
    Self: Sealed,
{
    const OID: u32 = desc::TEXT;
    const FORMAT: u16 = 0;
    const SQL_CAST: &'static str = "::ltree";

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        self.as_ref().payload(out)
    }
}

impl Param for Vec<u8> {
    const OID: u32 = desc::BYTEA;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        self.as_slice().payload(out)
    }
}

impl Param for crate::Uuid {
    const OID: u32 = desc::UUID;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        write_with_len(out, self.as_bytes())
    }
}

impl Param for &str {
    const OID: u32 = desc::TEXT;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        (*self).payload(out)
    }
}

pub(crate) trait Element: Param {
    const ARRAY_OID: u32;
}

impl Element for bool {
    const ARRAY_OID: u32 = 1000;
}

impl Element for &str {
    const ARRAY_OID: u32 = desc::TEXT_ARRAY;
}

impl<T: Element> Param for [T] {
    const OID: u32 = T::ARRAY_OID;

    fn payload(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        let count = count32(self.len())?;
        let mut edit = Edit::try_new(out.0.spare(), &[0; 4]).map_err(encode::Error::capacity)?;
        let (prefix, spare) = edit.parts();
        let mut values = encode::Writer(spare);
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
        values.complete::<0, _>(prefix, result)?;
        edit.commit();
        Ok(())
    }
}
