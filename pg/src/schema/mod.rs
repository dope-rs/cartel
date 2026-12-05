use crate::api::Wire;
use crate::protocol::{
    Reason,
    encode::Error,
    value::{decode, encode, encode::Param},
};
use desc::Validate as _;
use o3::base::marker::ThreadBound;
use std::mem;

pub mod array;
mod bind;
#[doc(hidden)]
pub mod desc;
pub(crate) mod sealed;

pub mod result;

#[doc(hidden)]
pub mod groups;
mod prepare;

pub use bind::Bind;
pub use prepare::Prepare;
pub(crate) use prepare::Cursor;

const LTREE_PROBE_NAME: &str = "__cartel_type_ltree";

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct QueryMeta<'a> {
    pub(crate) name: &'a str,
    pub(crate) sql: &'a str,
    pub(crate) param_oids: &'a [u32],
    pub(crate) result: result::Kind,
    pub(crate) dynamic_types: u8,
}

const _: () = assert!(mem::size_of::<QueryMeta<'_>>() == 7 * mem::size_of::<usize>());

impl QueryMeta<'_> {
    pub(crate) const fn check<Q: TypedQuery>() -> Result<(), Error> {
        let result = <Q::Result as result::Shape>::KIND;
        if matches!(result, result::Kind::Rows) != (Q::N_RESULT_COLS != 0)
            || (<Q::Result as result::Shape>::SCALAR && Q::N_RESULT_COLS != 1)
        {
            return Err(Error::ResultShape {
                kind: result,
                columns: Q::N_RESULT_COLS,
            });
        }
        if Q::STATEMENT_NAME.is_empty() {
            return Err(Error::StatementNameEmpty);
        }
        if is_same_name(Q::STATEMENT_NAME, LTREE_PROBE_NAME) {
            return Err(Error::StatementNameReserved);
        }
        if let Some(position) = nul(Q::STATEMENT_NAME) {
            return Err(Error::StatementNameNul { position });
        }
        if let Some(position) = nul(Q::SQL) {
            return Err(Error::StatementSqlNul { position });
        }
        if Q::N_RESULT_COLS > i16::MAX as u16 {
            return Err(Error::ResultCount {
                declared: Q::N_RESULT_COLS,
            });
        }
        if Q::N_PARAMS < 0 || Q::N_PARAMS as usize != Q::PARAM_OIDS.len() {
            return Err(Error::ParameterCount {
                declared: Q::N_PARAMS,
                types: Q::PARAM_OIDS.len(),
            });
        }
        if <Q::Wire<'_> as Wire<'_>>::BUFFERED != (Q::N_PARAMS != 0) {
            return Err(Error::ParameterStorage {
                parameters: Q::N_PARAMS,
                buffered: <Q::Wire<'_> as Wire<'_>>::BUFFERED,
            });
        }
        let params = Q::N_PARAMS as usize;
        if let Err(error) = Self::check_codes(Q::PARAM_FORMAT_CODES, params, FormatKind::Parameter)
        {
            return Err(error);
        }
        if let Err(error) = Self::check_codes(
            Q::RESULT_FORMAT_CODES,
            Q::N_RESULT_COLS as usize,
            FormatKind::Result,
        ) {
            return Err(error);
        }
        if let Err(error) =
            <Q::Row as Row>::Description::FORMATS.validate(Q::RESULT_FORMAT_CODES, Q::N_RESULT_COLS)
        {
            return Err(error);
        }
        Ok(())
    }

    const fn check_codes(formats: &[u16], expected: usize, kind: FormatKind) -> Result<(), Error> {
        if formats.len() > 1 && formats.len() != expected {
            return Err(match kind {
                FormatKind::Parameter => Error::ParameterFormatCount {
                    actual: formats.len(),
                    expected,
                },
                FormatKind::Result => Error::ResultFormatCount {
                    actual: formats.len(),
                    expected,
                },
            });
        }
        let mut index = 0;
        while index < formats.len() {
            let actual = formats[index];
            if actual > 1 {
                return Err(match kind {
                    FormatKind::Parameter => Error::ParameterFormat { index, actual },
                    FormatKind::Result => Error::ResultFormat { index, actual },
                });
            }
            index += 1;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum FormatKind {
    Parameter,
    Result,
}

pub(crate) const fn format_at(codes: &[u16], index: usize) -> u16 {
    match codes {
        [] => 0,
        [code] => *code,
        _ => codes[index],
    }
}

const fn is_same_name(left: &str, right: &str) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left.as_bytes()[index] != right.as_bytes()[index] {
            return false;
        }
        index += 1;
    }
    true
}

const fn nul(value: &str) -> Option<usize> {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == 0 {
            return Some(index);
        }
        index += 1;
    }
    None
}

pub trait TypedQuery {
    type Params<'p>: encode::Parameters<Self>;
    type Row: Row;
    type Result: result::Shape;
    type Wire<'d>: Wire<'d>;

    const STATEMENT_NAME: &str;
    const SQL: &str;
    const PARAM_OIDS: &[u32];
    const N_PARAMS: i16 = Self::PARAM_OIDS.len() as i16;
    const BIND: Bind<'static, Self>;
    const N_RESULT_COLS: u16 = <Self::Row as Row>::Description::FORMATS.write(&mut [], 0) as u16;

    const PARAM_FORMAT_CODES: &[u16] = &[1];
    const RESULT_FORMAT_CODES: &[u16] = &[1];
}

pub trait QueryGroup {
    #[doc(hidden)]
    type Items: groups::Items;
}

pub trait QuerySet: Sized {
    #[doc(hidden)]
    type Groups: groups::List;

    const PREPARE: Prepare<'static, Self>;
}

pub trait Row: Sized {
    type Description: desc::Validate;
    type View<'row>;

    fn decode<'row>(reader: &mut decode::RowReader<'row>)
    -> Result<Self::View<'row>, crate::Error>;

    fn decode_owned(reader: &mut decode::RowReader<'_>) -> Result<Self, crate::Error>;
}

impl Row for () {
    type Description = Self;
    type View<'row> = ();

    fn decode<'row>(_: &mut decode::RowReader<'row>) -> Result<Self::View<'row>, crate::Error> {
        Ok(())
    }

    fn decode_owned(_: &mut decode::RowReader<'_>) -> Result<Self, crate::Error> {
        Ok(())
    }
}

impl<A: Row, B: Row> Row for (A, B) {
    type Description = (A::Description, B::Description);
    type View<'row> = (A::View<'row>, B::View<'row>);

    fn decode<'row>(
        reader: &mut decode::RowReader<'row>,
    ) -> Result<Self::View<'row>, crate::Error> {
        Ok((A::decode(reader)?, B::decode(reader)?))
    }

    fn decode_owned(reader: &mut decode::RowReader<'_>) -> Result<Self, crate::Error> {
        Ok((A::decode_owned(reader)?, B::decode_owned(reader)?))
    }
}

impl<T: Field> Row for T {
    type Description = Self;
    type View<'row> = T::View<'row>;

    fn decode<'row>(reader: &mut decode::RowReader<'row>) -> Result<T::View<'row>, crate::Error> {
        reader.read::<T>().map_err(crate::Error::Protocol)
    }

    fn decode_owned(reader: &mut decode::RowReader<'_>) -> Result<Self, crate::Error> {
        T::into_owned(T::decode(reader)?)
    }
}

#[doc(hidden)]
pub trait Field: sealed::Sealed + Sized {
    type View<'row>;
    const TARGET: desc::Target;
    const FORMAT: u16 = 1;
    const DYNAMIC_TYPES: u8 = 0;

    fn read<'row>(column: decode::Column<'row>) -> Result<Self::View<'row>, Reason>;
    fn null<'row>(column: u16) -> Result<Self::View<'row>, Reason> {
        Err(Reason::ColumnNull { column })
    }
    fn into_owned<'row>(value: Self::View<'row>) -> Result<Self, crate::Error>;
}

impl<T: Field + Nullable> Field for Option<T> {
    type View<'row> = Option<T::View<'row>>;
    const TARGET: desc::Target = T::TARGET;
    const FORMAT: u16 = T::FORMAT;
    const DYNAMIC_TYPES: u8 = T::DYNAMIC_TYPES;

    fn read<'row>(column: decode::Column<'row>) -> Result<Self::View<'row>, Reason> {
        T::read(column).map(Some)
    }

    fn null<'row>(_: u16) -> Result<Self::View<'row>, Reason> {
        Ok(None)
    }

    fn into_owned<'row>(value: Self::View<'row>) -> Result<Self, crate::Error> {
        value.map(T::into_owned).transpose()
    }
}

trait Nullable {}

impl<T: Scalar> Nullable for T {}
impl Nullable for String {}
impl Nullable for crate::Text {}
impl Nullable for crate::Jsonb {}
impl Nullable for crate::Ltree {}
impl Nullable for Vec<u8> {}

trait Scalar: Copy {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason>;
}

impl<T: Scalar + Param> Field for T {
    type View<'row> = Self;
    const TARGET: desc::Target = desc::Target::Exact(T::OID);

    fn read<'row>(column: decode::Column<'row>) -> Result<Self, Reason> {
        <T as Scalar>::read(column)
    }

    fn into_owned<'row>(value: Self) -> Result<Self, crate::Error> {
        Ok(value)
    }
}

impl Scalar for bool {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        column.read_bool()
    }
}

impl Scalar for i16 {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_be_bytes(*column.fixed()?))
    }
}

impl Scalar for i32 {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_be_bytes(*column.fixed()?))
    }
}

impl Scalar for i64 {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_be_bytes(*column.fixed()?))
    }
}

impl Scalar for f32 {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_be_bytes(*column.fixed()?))
    }
}

impl Scalar for f64 {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_be_bytes(*column.fixed()?))
    }
}

impl Field for String {
    type View<'row> = &'row str;
    const TARGET: desc::Target = desc::Target::String;

    fn read<'row>(column: decode::Column<'row>) -> Result<&'row str, Reason> {
        Ok(column.text()?.as_str())
    }

    fn into_owned<'row>(value: &'row str) -> Result<Self, crate::Error> {
        crate::Error::try_string(value)
    }
}

impl Field for crate::Text {
    type View<'row> = &'row str;
    const TARGET: desc::Target = desc::Target::String;

    fn read<'row>(column: decode::Column<'row>) -> Result<&'row str, Reason> {
        Ok(column.text()?.as_str())
    }

    fn into_owned<'row>(value: &'row str) -> Result<Self, crate::Error> {
        Ok(Self((crate::Error::try_string(value)?, ThreadBound::NEW)))
    }
}

impl Field for crate::Jsonb {
    type View<'row> = &'row str;
    const TARGET: desc::Target = desc::Target::Exact(desc::JSONB);

    fn read<'row>(column: decode::Column<'row>) -> Result<&'row str, Reason> {
        Ok(column.json()?.as_str())
    }

    fn into_owned<'row>(value: &'row str) -> Result<Self, crate::Error> {
        Ok(Self((crate::Error::try_string(value)?, ThreadBound::NEW)))
    }
}

impl Field for crate::Ltree {
    type View<'row> = &'row str;
    const TARGET: desc::Target = desc::Target::Ltree;
    const FORMAT: u16 = 0;
    const DYNAMIC_TYPES: u8 = desc::DYNAMIC_LTREE;

    fn read<'row>(column: decode::Column<'row>) -> Result<&'row str, Reason> {
        Ok(column.text()?.as_str())
    }

    fn into_owned<'row>(value: &'row str) -> Result<Self, crate::Error> {
        Ok(Self((crate::Error::try_string(value)?, ThreadBound::NEW)))
    }
}

impl Field for Vec<u8> {
    type View<'row> = &'row [u8];
    const TARGET: desc::Target = desc::Target::Exact(desc::BYTEA);

    fn read<'row>(column: decode::Column<'row>) -> Result<&'row [u8], Reason> {
        Ok(column.bytes())
    }

    fn into_owned<'row>(value: &'row [u8]) -> Result<Self, crate::Error> {
        crate::Error::try_copy(value)
    }
}

impl Scalar for crate::Uuid {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_bytes(*column.fixed()?))
    }
}

impl Scalar for crate::Timestamp {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self(i64::from_be_bytes(*column.fixed()?)))
    }
}

impl Scalar for crate::Date {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self(i32::from_be_bytes(*column.fixed()?)))
    }
}

impl Field for Vec<i32> {
    type View<'row> = array::Array<'row, i32>;
    const TARGET: desc::Target = desc::Target::Exact(desc::INT4_ARRAY);

    fn read<'row>(column: decode::Column<'row>) -> Result<array::Array<'row, i32>, Reason> {
        column.array(decode::ArrayElement::Exact(desc::INT4))
    }

    fn into_owned<'row>(value: array::Array<'row, i32>) -> Result<Self, crate::Error> {
        value.try_collect()
    }
}

impl Field for Vec<i64> {
    type View<'row> = array::Array<'row, i64>;
    const TARGET: desc::Target = desc::Target::Exact(desc::INT8_ARRAY);

    fn read<'row>(column: decode::Column<'row>) -> Result<array::Array<'row, i64>, Reason> {
        column.array(decode::ArrayElement::Exact(desc::INT8))
    }

    fn into_owned<'row>(value: array::Array<'row, i64>) -> Result<Self, crate::Error> {
        value.try_collect()
    }
}

impl Field for Vec<String> {
    type View<'row> = array::Array<'row, &'row str>;
    const TARGET: desc::Target = desc::Target::StringArray;

    fn read<'row>(column: decode::Column<'row>) -> Result<array::Array<'row, &'row str>, Reason> {
        column.array(decode::ArrayElement::String)
    }

    fn into_owned<'row>(value: array::Array<'row, &'row str>) -> Result<Self, crate::Error> {
        value.try_collect()
    }
}
