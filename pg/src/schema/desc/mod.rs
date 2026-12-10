use crate::protocol::{Reason, value::decode::RowReader};
use crate::schema::{self, Row, result};
use std::{marker::PhantomData, mem, num};
mod formats;
mod registry;

#[doc(hidden)]
pub use formats::Formats;

#[doc(hidden)]
pub struct Encoding<R, const N: usize>(PhantomData<fn() -> R>);

impl<R: Row, const N: usize> Encoding<R, N> {
    pub const CODES: &[u16] = Formats::codes::<false>(
        &const {
            let mut codes = [1; N];
            R::Description::FORMATS.write(&mut codes, 0);
            codes
        },
    );
}
#[doc(hidden)]
pub use registry::Registry;
pub(crate) const DYNAMIC_LTREE: u8 = 1;

pub(crate) const BYTEA: u32 = 17;
pub(crate) const NAME: u32 = 19;
pub(crate) const TEXT: u32 = 25;
pub(crate) const BPCHAR: u32 = 1042;
pub(crate) const VARCHAR: u32 = 1043;
pub(crate) const NAME_ARRAY: u32 = 1003;
pub(crate) const TEXT_ARRAY: u32 = 1009;
pub(crate) const BPCHAR_ARRAY: u32 = 1014;
pub(crate) const VARCHAR_ARRAY: u32 = 1015;
pub(crate) const JSONB: u32 = 3802;

#[doc(hidden)]
pub enum Target {
    Exact(u32),
    String,
    StringArray,
    Ltree,
}

#[doc(hidden)]
pub struct Types<'a> {
    bytes: &'a [u8],
    expected: u16,
    index: u16,
    registry: Registry,
}

impl<'a> Types<'a> {
    pub(crate) fn new(
        payload: &'a [u8],
        expected: u16,
        registry: Registry,
    ) -> Result<Self, crate::Error> {
        let [count0, count1, bytes @ ..] = payload else {
            return Err(crate::Error::DescriptionRowCountTruncated {
                actual: payload.len(),
            });
        };
        let signed = i16::from_be_bytes([*count0, *count1]);
        if signed < 0 {
            return Err(crate::Error::DescriptionRowCountNegative { actual: signed });
        }
        let count = signed as u16;
        if count != expected {
            return Err(crate::Error::DescriptionColumnCount {
                actual: count,
                expected,
            });
        }
        Ok(Self {
            bytes,
            expected: count,
            index: 0,
            registry,
        })
    }

    fn next_oid(&mut self) -> Result<u32, crate::Error> {
        if self.index == self.expected {
            return Err(crate::Error::DescriptionDecoderOverflow {
                actual: usize::from(self.index) + 1,
                expected: self.expected,
            });
        }
        let mut bytes = self.bytes.iter();
        if !bytes.any(|byte| *byte == 0) {
            return Err(crate::Error::DescriptionFieldName {
                actual: self.bytes.len(),
            });
        }
        let metadata = bytes.as_slice();
        let [
            _,
            _,
            _,
            _,
            _,
            _,
            oid0,
            oid1,
            oid2,
            oid3,
            _,
            _,
            _,
            _,
            _,
            _,
            format0,
            format1,
            tail @ ..,
        ] = metadata
        else {
            return Err(crate::Error::DescriptionFieldMetadata {
                actual: metadata.len(),
            });
        };
        let oid = u32::from_be_bytes([*oid0, *oid1, *oid2, *oid3]);
        let format = i16::from_be_bytes([*format0, *format1]);
        if format != 0 {
            return Err(crate::Error::DescriptionFieldFormat { actual: format });
        }
        self.bytes = tail;
        self.index += 1;
        Ok(oid)
    }

    pub(crate) fn finish(self) -> Result<(), crate::Error> {
        if self.index != self.expected {
            return Err(crate::Error::DescriptionUnvalidated {
                actual: self.index,
                expected: self.expected,
            });
        }
        if !self.bytes.is_empty() {
            return Err(crate::Error::DescriptionRowTrailing {
                actual: self.bytes.len(),
            });
        }
        Ok(())
    }
}

const _: () = assert!(mem::size_of::<Types<'_>>() == mem::size_of::<(&[u8], [u16; 2], Registry)>());

#[doc(hidden)]
pub trait Validate {
    const DYNAMIC_TYPES: u8 = 0;
    const FIXED_BYTES: usize = 0;
    const FORMAT: u16 = 1;
    const FORMATS: Formats<'_> = Formats::Value(Self::FORMAT);

    fn validate(types: &mut Types<'_>) -> Result<(), crate::Error>;
    fn values(reader: &mut RowReader<'_>) -> Result<(), crate::Error>;
}

impl Validate for () {
    const FORMATS: Formats<'_> = Formats::Row(&[]);

    fn validate(_: &mut Types<'_>) -> Result<(), crate::Error> {
        Ok(())
    }

    fn values(_: &mut RowReader<'_>) -> Result<(), crate::Error> {
        Ok(())
    }
}

impl<A: Validate, B: Validate> Validate for (A, B) {
    const DYNAMIC_TYPES: u8 = A::DYNAMIC_TYPES | B::DYNAMIC_TYPES;
    const FIXED_BYTES: usize = A::FIXED_BYTES + B::FIXED_BYTES;
    const FORMATS: Formats<'_> = Formats::Row(&[A::FORMATS, B::FORMATS]);

    fn validate(types: &mut Types<'_>) -> Result<(), crate::Error> {
        A::validate(types)?;
        B::validate(types)
    }

    fn values(reader: &mut RowReader<'_>) -> Result<(), crate::Error> {
        A::values(reader)?;
        B::values(reader)
    }
}

impl<T: schema::Field> Validate for T {
    const DYNAMIC_TYPES: u8 = T::DYNAMIC_TYPES;
    const FIXED_BYTES: usize = T::FIXED_BYTES;
    const FORMAT: u16 = T::FORMAT;

    fn values(reader: &mut RowReader<'_>) -> Result<(), crate::Error> {
        T::check(<T as schema::Row>::decode(reader)?)
    }

    fn validate(types: &mut Types<'_>) -> Result<(), crate::Error> {
        let actual = types.next_oid()?;
        match T::TARGET {
            Target::Exact(expected) if actual == expected => Ok(()),
            Target::Exact(expected) => Err(crate::Error::DescriptionOid { actual, expected }),
            Target::String if matches!(actual, NAME | TEXT | BPCHAR | VARCHAR) => Ok(()),
            Target::String => Err(crate::Error::DescriptionStringOid { actual }),
            Target::StringArray
                if matches!(
                    actual,
                    NAME_ARRAY | TEXT_ARRAY | BPCHAR_ARRAY | VARCHAR_ARRAY
                ) =>
            {
                Ok(())
            }
            Target::StringArray => Err(crate::Error::DescriptionStringArrayOid { actual }),
            Target::Ltree => match types.registry.ltree {
                Some(expected) if expected.get() == actual => Ok(()),
                Some(expected) => Err(crate::Error::DescriptionLtreeOid {
                    actual,
                    expected: expected.get(),
                }),
                None => Err(crate::Error::Protocol(Reason::LtreeMissing)),
            },
        }
    }
}

impl Types<'_> {
    pub(crate) fn parameters(payload: &[u8], expected: &[u32]) -> Result<(), crate::Error> {
        let [count0, count1, tail @ ..] = payload else {
            return Err(crate::Error::DescriptionParameterCountTruncated {
                actual: payload.len(),
            });
        };
        let signed = i16::from_be_bytes([*count0, *count1]);
        if signed < 0 {
            return Err(crate::Error::DescriptionParameterCountNegative { actual: signed });
        }
        let count = signed as u16;
        if usize::from(count) != expected.len() {
            return Err(crate::Error::DescriptionParameterCount {
                actual: count,
                expected: expected.len(),
            });
        }
        let mut bytes = tail;
        for (index, want) in expected.iter().enumerate() {
            let [oid0, oid1, oid2, oid3, tail @ ..] = bytes else {
                return Err(crate::Error::DescriptionParameterOidTruncated {
                    index,
                    actual: bytes.len(),
                });
            };
            let actual = u32::from_be_bytes([*oid0, *oid1, *oid2, *oid3]);
            if actual != *want {
                return Err(crate::Error::DescriptionParameterOid {
                    index,
                    actual,
                    expected: *want,
                });
            }
            bytes = tail;
        }
        if !bytes.is_empty() {
            return Err(crate::Error::DescriptionParameterTrailing {
                actual: bytes.len(),
            });
        }
        Ok(())
    }

    pub(crate) fn ltree_oid(payload: &[u8]) -> Result<num::NonZero<u32>, crate::Error> {
        let mut types = Types::new(payload, 1, Registry::default())?;
        let oid = types.next_oid()?;
        types.finish()?;
        num::NonZero::new(oid).ok_or(crate::Error::DescriptionLtreeOidZero)
    }

    #[doc(hidden)]
    pub fn query<Q: schema::TypedQuery>(
        payload: &[u8],
        registry: Registry,
    ) -> Result<(), crate::Error> {
        if !matches!(<Q::Result as result::Shape>::KIND, result::Kind::Rows) {
            return Err(crate::Error::DescriptionUnexpectedRows);
        }
        let mut types = Types::new(payload, Q::N_RESULT_COLS, registry)?;
        <Q::Row as Row>::Description::validate(&mut types)?;
        types.finish()
    }
}
