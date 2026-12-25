use crate::row;
use o3::{data::bytes::json, proof::range};

mod array;
mod even;
mod fault;
mod field;
mod fixed;
mod oid;
mod param;
mod served;
mod sure;

pub use array::Array;
#[doc(hidden)]
pub use even::Even;
pub use fault::{cause::Cause, invalid::Invalid, refused::Refused};
pub use field::Field;
pub(crate) use fixed::Fixed;
pub(crate) use oid::{Kind, Oid};
pub use param::Param;
pub(crate) use served::Served;
pub use sure::Sure;

pub trait Value: Sized {
    type View<'l>: Copy;
    const TYPES: &[u32];
    const ARRAYS: &[u32] = &[];
    /// the bytes of a value, when each has as many
    const SIZE: Option<usize> = None;
    const TEXT: bool = false;
    const HOLES: bool = false;
    const SURE: Option<Sure<Self>> = None;
    fn read(field: Field<'_>) -> Result<Self::View<'_>, Cause>;
    fn item(field: Field<'_>) -> Result<Self::View<'_>, Cause> {
        Self::read(field)
    }
    fn own(view: Self::View<'_>) -> Result<Self, Cause>;
}

impl<T: Fixed> Value for T {
    type View<'l> = Self;
    const TYPES: &[u32] = &[T::KIND.one];
    const ARRAYS: &[u32] = &[T::KIND.many];
    const SIZE: Option<usize> = Some(size_of::<T::Bytes>());
    const SURE: Option<Sure<Self>> = Sure::YES;
    fn read(field: Field<'_>) -> Result<Self, Cause> {
        let bytes = field.bytes();
        match bytes.try_into() {
            Ok(bytes) => T::load(bytes),
            Err(_) => Err(Cause::Size(bytes.len())),
        }
    }
    fn own(view: Self) -> Result<Self, Cause> {
        Ok(view)
    }
}

cartel_gen::each! {
    [i16, i32, i64]
    impl<C: range::Clause> Value for range::Fitted<Each, C> {
        type View<'l> = Self;
        const TYPES: &[u32] = <Each as Value>::TYPES;
        const ARRAYS: &[u32] = <Each as Value>::ARRAYS;
        const SIZE: Option<usize> = <Each as Value>::SIZE;
        fn read(field: Field<'_>) -> Result<Self, Cause> {
            let n = <Each as Value>::read(field)?;
            Self::try_new(n).map_err(|_diverge| Cause::away(n))
        }
        fn own(view: Self) -> Result<Self, Cause> {
            Ok(view)
        }
    }
}

impl<C: range::Clause> Value for range::Fitted<u32, C> {
    type View<'l> = Self;
    const TYPES: &[u32] = <i64 as Value>::TYPES;
    const ARRAYS: &[u32] = <i64 as Value>::ARRAYS;
    const SIZE: Option<usize> = <i64 as Value>::SIZE;
    fn read(field: Field<'_>) -> Result<Self, Cause> {
        let n = <i64 as Value>::read(field)?;
        Self::try_new(n).map_err(|_diverge| Cause::away(n))
    }
    fn own(view: Self) -> Result<Self, Cause> {
        Ok(view)
    }
}

impl Value for String {
    type View<'l> = &'l str;
    const TYPES: &[u32] = &[
        Oid::TEXT.one,
        Oid::VARCHAR.one,
        Oid::BPCHAR.one,
        Oid::NAME.one,
    ];
    const ARRAYS: &[u32] = &[
        Oid::TEXT.many,
        Oid::VARCHAR.many,
        Oid::BPCHAR.many,
        Oid::NAME.many,
    ];
    const TEXT: bool = true;
    const SURE: Option<Sure<Self>> = Sure::YES;
    #[inline(always)]
    fn read(field: Field<'_>) -> Result<&str, Cause> {
        field.text()
    }
    fn own(view: &str) -> Result<Self, Cause> {
        Ok(view.into())
    }
}

impl Value for Vec<u8> {
    type View<'l> = &'l [u8];
    const TYPES: &[u32] = &[Oid::BYTEA.one];
    const ARRAYS: &[u32] = &[Oid::BYTEA.many];
    const SURE: Option<Sure<Self>> = Sure::YES;
    fn read(field: Field<'_>) -> Result<&[u8], Cause> {
        Ok(field.bytes())
    }
    fn own(view: &[u8]) -> Result<Self, Cause> {
        Ok(view.into())
    }
}

impl<T: row::Read<Own = T, Parts: row::Cell>> Value for Vec<T> {
    type View<'l> = Array<'l, T>;
    const TYPES: &[u32] = {
        use crate::row::Cell;
        assert!(
            !T::Parts::LEAF.arrays.is_empty(),
            "PostgreSQL has no array of this type"
        );
        T::Parts::LEAF.arrays
    };
    const HOLES: bool = <T::Parts as row::Cell>::NULL;
    fn read(field: Field<'_>) -> Result<Self::View<'_>, Cause> {
        let types = <T::Parts as row::Cell>::LEAF.types;
        let (axes, rest) = field.bytes().split_first_chunk().ok_or(Cause::Short)?;
        let (flags, rest) = rest.split_first_chunk().ok_or(Cause::Short)?;
        let (oid, rest) = rest.split_first_chunk().ok_or(Cause::Short)?;
        let axes = i32::from_be_bytes(*axes);
        if !matches!(axes, 0 | 1) {
            return Err(Cause::Axes(axes));
        }
        let oid = u32::from_be_bytes(*oid);
        if !types.contains(&oid) {
            return Err(Cause::Type(oid));
        }
        let flags = u32::from_be_bytes(*flags);
        if flags > 1 {
            return Err(Cause::Header(flags));
        }
        if axes == 0 {
            return Array::new(0, rest);
        }
        let (count, rest) = rest.split_first_chunk().ok_or(Cause::Short)?;
        let (_, rest) = rest.split_first_chunk::<4>().ok_or(Cause::Short)?;
        Array::new(i32::from_be_bytes(*count) as usize, rest)
    }
    fn own(view: Self::View<'_>) -> Result<Self, Cause> {
        let mut values = Vec::with_capacity(view.len());
        for item in view {
            values.push(T::own(item?)?);
        }
        Ok(values)
    }
}

impl Value for json::Raw<String> {
    type View<'l> = json::Raw<&'l str>;
    const TYPES: &[u32] = &[Oid::JSONB.one];
    const ARRAYS: &[u32] = &[Oid::JSONB.many];
    const TEXT: bool = true;
    const SURE: Option<Sure<Self>> = Sure::YES;
    fn read(field: Field<'_>) -> Result<Self::View<'_>, Cause> {
        Ok(Served(field.text()?).into())
    }
    fn item(field: Field<'_>) -> Result<Self::View<'_>, Cause> {
        Self::read(field.json()?)
    }
    fn own(view: Self::View<'_>) -> Result<Self, Cause> {
        Ok(Served(String::from(view.into_inner())).into())
    }
}

impl Value for json::Strings<Vec<u8>> {
    type View<'l> = json::Strings<&'l [u8]>;
    const TYPES: &[u32] = &[Oid::JSONB.one];
    const ARRAYS: &[u32] = &[Oid::JSONB.many];
    const TEXT: bool = true;
    fn read(field: Field<'_>) -> Result<Self::View<'_>, Cause> {
        json::Strings::read(field.bytes()).map_err(|fault| match fault.cause {
            json::Cause::Utf8 => Cause::Text(fault.at),
            _ => Cause::Json(fault),
        })
    }
    fn item(field: Field<'_>) -> Result<Self::View<'_>, Cause> {
        Self::read(field.json()?)
    }
    fn own(view: Self::View<'_>) -> Result<Self, Cause> {
        use o3::store::layout::Starved;
        Ok(Starved::settle(Self::try_from(view)))
    }
}
