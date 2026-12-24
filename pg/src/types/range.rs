use crate::{row, value};
use cartel_core::sql;
use o3::data::bytes::write;
use std::ops;

/// a type of which PostgreSQL has a range
pub trait Ranged: for<'l> value::Value<View<'l> = Self> {
    const RANGE: value::Oid;
}

impl Ranged for i32 {
    const RANGE: value::Oid = value::Oid::RANGE4;
}

impl Ranged for i64 {
    const RANGE: value::Oid = value::Oid::RANGE8;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Range<T> {
    Empty,
    Bounds(ops::Bound<T>, ops::Bound<T>),
}

impl<T: Ranged> sql::Input for Range<T> {
    type Base = Self;
    type Null = sql::Required;
}

fn bound<T: Ranged>(
    fields: &mut row::Fields<'_>,
    flags: u8,
) -> Result<ops::Bound<T>, value::Cause> {
    if flags & 8 != 0 {
        return Ok(ops::Bound::Unbounded);
    }
    let item = T::read(fields.next()?.ok_or(value::Cause::Null)?)?;
    Ok(if flags & 2 != 0 {
        ops::Bound::Included(item)
    } else {
        ops::Bound::Excluded(item)
    })
}

fn decode<T: Ranged>(bytes: &[u8]) -> Result<Range<T>, value::Cause> {
    let (&flags, body) = bytes.split_first().ok_or(value::Cause::Short)?;
    let mut fields = row::Fields(body);
    let range = if flags == 1 {
        Range::Empty
    } else {
        if flags & !30 != 0 || flags & 10 == 10 || flags & 20 == 20 {
            return Err(value::Cause::Flags(flags));
        }
        Range::Bounds(bound(&mut fields, flags)?, bound(&mut fields, flags >> 1)?)
    };
    fields.end()?;
    Ok(range)
}

impl<T: Ranged + Copy> value::Value for Range<T> {
    type View<'l> = Self;
    const TYPES: &[u32] = &[T::RANGE.one];
    const ARRAYS: &[u32] = &[T::RANGE.many];
    const SURE: Option<value::Sure<Self>> = value::Sure::YES;
    fn read(field: value::Field<'_>) -> Result<Self, value::Cause> {
        decode(field.bytes())
    }
    fn own(view: Self) -> Result<Self, value::Cause> {
        Ok(view)
    }
}

fn part<T>(bound: &ops::Bound<T>) -> (u8, Option<&T>) {
    match bound {
        ops::Bound::Unbounded => (8, None),
        ops::Bound::Included(n) => (2, Some(n)),
        ops::Bound::Excluded(n) => (0, Some(n)),
    }
}

impl<T: Ranged + value::Param> value::Param for Range<T> {
    const TYPE: u32 = T::RANGE.one;
    const ARRAY: u32 = T::RANGE.many;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        use o3::data::bytes::write::Scribe as _;
        let Self::Bounds(low, high) = self else {
            return Ok(out.put([0, 0, 0, 1, 1])?);
        };
        let (a, left) = part(low);
        let (b, right) = part(high);
        let count = usize::from(left.is_some()) + usize::from(right.is_some());
        let size = 1 + count as i32 * const { 4 + size_of::<T>() as i32 };
        out.put((size.to_be_bytes(), [a | (b << 1)]))?;
        if let Some(item) = left {
            item.write(out)?;
        }
        if let Some(item) = right {
            item.write(out)?;
        }
        Ok(())
    }
}
