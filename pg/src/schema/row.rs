use crate::dsl::shape::BatchColumn;
use crate::protocol::{Reason, value::decode, value::encode::Param};
use crate::schema::{Description, Project, array, desc};
use o3::base::marker::ThreadBound;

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

impl<A: Project, B: Project> Row for (A, B) {
    type Description = (Description<A>, Description<B>);
    type View<'row> = (A::View<'row>, B::View<'row>);

    #[inline(always)]
    fn decode<'row>(
        reader: &mut decode::RowReader<'row>,
    ) -> Result<Self::View<'row>, crate::Error> {
        Ok((reader.project::<A>()?, reader.project::<B>()?))
    }

    #[inline(always)]
    fn decode_owned(reader: &mut decode::RowReader<'_>) -> Result<Self, crate::Error> {
        Ok((reader.project_owned::<A>()?, reader.project_owned::<B>()?))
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

pub(crate) mod sealed {
    pub trait Sealed {}
    pub(crate) trait Nullable {}

    impl<T: Nullable> Sealed for T {}
    impl<T: super::Field + Nullable> Sealed for Option<T> {}
    impl Sealed for Vec<i32> {}
    impl Sealed for Vec<i64> {}
    impl Sealed for Vec<String> {}

    impl<T: super::Scalar> Nullable for T {}
    impl Nullable for String {}
    impl Nullable for crate::Text {}
    impl Nullable for crate::Jsonb {}
    impl Nullable for crate::Ltree {}
    impl Nullable for Vec<u8> {}
}

impl<T: Field + sealed::Nullable> Field for Option<T> {
    type View<'row> = Option<T::View<'row>>;
    const TARGET: desc::Target = T::TARGET;
    const FORMAT: u16 = T::FORMAT;
    const DYNAMIC_TYPES: u8 = T::DYNAMIC_TYPES;

    #[inline]
    fn read<'row>(column: decode::Column<'row>) -> Result<Self::View<'row>, Reason> {
        T::read(column).map(Some)
    }

    fn null<'row>(_: u16) -> Result<Self::View<'row>, Reason> {
        Ok(None)
    }

    #[inline]
    fn into_owned<'row>(value: Self::View<'row>) -> Result<Self, crate::Error> {
        value.map(T::into_owned).transpose()
    }
}

trait Scalar: Copy {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason>;
}

impl<T: Scalar + Param> BatchColumn for T {
    type Item<'data> = T;
}

impl BatchColumn for String {
    type Item<'data> = &'data str;
}

impl BatchColumn for Vec<u8> {
    type Item<'data> = &'data [u8];
}

impl BatchColumn for crate::Ltree {
    type Item<'data> = Self;
}

impl<T: Scalar + Param> Field for T {
    type View<'row> = Self;
    const TARGET: desc::Target = desc::Target::Exact(T::OID);

    #[inline(always)]
    fn read<'row>(column: decode::Column<'row>) -> Result<Self, Reason> {
        <T as Scalar>::read(column)
    }

    #[inline]
    fn into_owned<'row>(value: Self) -> Result<Self, crate::Error> {
        Ok(value)
    }
}

impl Scalar for bool {
    #[inline(always)]
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        column.read_bool()
    }
}

impl Scalar for i16 {
    #[inline(always)]
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_be_bytes(*column.fixed()?))
    }
}

impl Scalar for i32 {
    #[inline(always)]
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_be_bytes(*column.fixed()?))
    }
}

impl Scalar for i64 {
    #[inline(always)]
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_be_bytes(*column.fixed()?))
    }
}

impl Scalar for f32 {
    #[inline(always)]
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_be_bytes(*column.fixed()?))
    }
}

impl Scalar for f64 {
    #[inline(always)]
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_be_bytes(*column.fixed()?))
    }
}

impl Field for String {
    type View<'row> = &'row str;
    const TARGET: desc::Target = desc::Target::String;

    #[inline]
    fn read<'row>(column: decode::Column<'row>) -> Result<&'row str, Reason> {
        column.text()
    }

    #[inline]
    fn into_owned<'row>(value: &'row str) -> Result<Self, crate::Error> {
        crate::Error::try_string(value)
    }
}

impl Field for crate::Text {
    type View<'row> = &'row str;
    const TARGET: desc::Target = desc::Target::String;

    #[inline]
    fn read<'row>(column: decode::Column<'row>) -> Result<&'row str, Reason> {
        column.text()
    }

    #[inline]
    fn into_owned<'row>(value: &'row str) -> Result<Self, crate::Error> {
        Ok(Self((crate::Error::try_string(value)?, ThreadBound::NEW)))
    }
}

impl Field for crate::Jsonb {
    type View<'row> = &'row str;
    const TARGET: desc::Target = desc::Target::Exact(desc::JSONB);

    #[inline]
    fn read<'row>(column: decode::Column<'row>) -> Result<&'row str, Reason> {
        column.json()
    }

    #[inline]
    fn into_owned<'row>(value: &'row str) -> Result<Self, crate::Error> {
        Ok(Self((crate::Error::try_string(value)?, ThreadBound::NEW)))
    }
}

impl Field for crate::Ltree {
    type View<'row> = &'row str;
    const TARGET: desc::Target = desc::Target::Ltree;
    const FORMAT: u16 = 0;
    const DYNAMIC_TYPES: u8 = desc::DYNAMIC_LTREE;

    #[inline]
    fn read<'row>(column: decode::Column<'row>) -> Result<&'row str, Reason> {
        column.text()
    }

    #[inline]
    fn into_owned<'row>(value: &'row str) -> Result<Self, crate::Error> {
        Ok(Self((crate::Error::try_string(value)?, ThreadBound::NEW)))
    }
}

impl Field for Vec<u8> {
    type View<'row> = &'row [u8];
    const TARGET: desc::Target = desc::Target::Exact(desc::BYTEA);

    #[inline]
    fn read<'row>(column: decode::Column<'row>) -> Result<&'row [u8], Reason> {
        Ok(column.bytes())
    }

    #[inline]
    fn into_owned<'row>(value: &'row [u8]) -> Result<Self, crate::Error> {
        crate::Error::try_copy(value)
    }
}

impl Scalar for crate::Uuid {
    #[inline(always)]
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_bytes(*column.fixed()?))
    }
}

impl Scalar for crate::Timestamp {
    #[inline(always)]
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self(i64::from_be_bytes(*column.fixed()?)))
    }
}

impl Scalar for crate::Date {
    #[inline(always)]
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self(i32::from_be_bytes(*column.fixed()?)))
    }
}

impl Field for Vec<i32> {
    type View<'row> = array::Array<'row, i32>;
    const TARGET: desc::Target = desc::Target::Exact(desc::INT4_ARRAY);

    #[inline]
    fn read<'row>(column: decode::Column<'row>) -> Result<array::Array<'row, i32>, Reason> {
        column.array(decode::ArrayElement::Exact(desc::INT4))
    }

    #[inline]
    fn into_owned<'row>(value: array::Array<'row, i32>) -> Result<Self, crate::Error> {
        value.try_collect()
    }
}

impl Field for Vec<i64> {
    type View<'row> = array::Array<'row, i64>;
    const TARGET: desc::Target = desc::Target::Exact(desc::INT8_ARRAY);

    #[inline]
    fn read<'row>(column: decode::Column<'row>) -> Result<array::Array<'row, i64>, Reason> {
        column.array(decode::ArrayElement::Exact(desc::INT8))
    }

    #[inline]
    fn into_owned<'row>(value: array::Array<'row, i64>) -> Result<Self, crate::Error> {
        value.try_collect()
    }
}

impl Field for Vec<String> {
    type View<'row> = array::Array<'row, &'row str>;
    const TARGET: desc::Target = desc::Target::StringArray;

    #[inline]
    fn read<'row>(column: decode::Column<'row>) -> Result<array::Array<'row, &'row str>, Reason> {
        column.array(decode::ArrayElement::String)
    }

    #[inline]
    fn into_owned<'row>(value: array::Array<'row, &'row str>) -> Result<Self, crate::Error> {
        value.try_collect()
    }
}
