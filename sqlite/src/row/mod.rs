mod class;
mod kind;
mod reader;
mod sealed;

use crate::row;
pub(crate) use sealed::Sealed;

pub use class::Class;
pub use kind::Kind;
use o3::alloc::{Global, array};

#[doc(hidden)]
pub use reader::Reader;
pub use sealed::retainer::Retainer;

pub trait Decode: Sealed + Sized {
    const N_COLS: usize;
    type Description;
    type Borrowed<'row>: Copy;

    fn borrow<'row>(row: &mut Reader<'row>) -> Result<Self::Borrowed<'row>, crate::Error>;

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut Retainer<'arena, T>,
    ) -> Result<Self::Borrowed<'arena>, crate::Error>;
}

pub trait Scalar: Copy {
    type Fields: Decode;
    fn from_fields(value: <Self::Fields as Decode>::Borrowed<'_>) -> Result<Self, crate::Error>;
}

pub trait Record {
    type Fields: Decode;
    type Borrowed<'row>: Copy;

    fn from_fields<'row>(
        value: <Self::Fields as Decode>::Borrowed<'row>,
    ) -> Result<Self::Borrowed<'row>, crate::Error>;

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut Retainer<'arena, T>,
    ) -> Result<Self::Borrowed<'arena>, crate::Error>;
}

impl<S: Scalar> Record for S {
    type Fields = S::Fields;
    type Borrowed<'row> = S;

    fn from_fields<'row>(
        value: <S::Fields as Decode>::Borrowed<'row>,
    ) -> Result<Self::Borrowed<'row>, crate::Error> {
        S::from_fields(value)
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self,
        _: &mut Retainer<'arena, T>,
    ) -> Result<Self, crate::Error> {
        Ok(value)
    }
}

impl<R: Record> Decode for R {
    type Description = <R::Fields as Decode>::Description;
    const N_COLS: usize = R::Fields::N_COLS;
    type Borrowed<'row> = R::Borrowed<'row>;

    fn borrow<'row>(row: &mut Reader<'row>) -> Result<Self::Borrowed<'row>, crate::Error> {
        R::from_fields(R::Fields::borrow(row)?)
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut Retainer<'arena, T>,
    ) -> Result<Self::Borrowed<'arena>, crate::Error> {
        R::retain(value, state)
    }
}

impl Decode for String {
    type Description = Self;
    const N_COLS: usize = 1;
    type Borrowed<'row> = &'row str;

    fn borrow<'row>(row: &mut Reader<'row>) -> Result<Self::Borrowed<'row>, crate::Error> {
        row.text()
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut Retainer<'arena, T>,
    ) -> Result<Self::Borrowed<'arena>, crate::Error> {
        state.text(value)
    }
}

impl Decode for Vec<u8> {
    type Description = Self;
    const N_COLS: usize = 1;
    type Borrowed<'row> = &'row [u8];

    fn borrow<'row>(row: &mut Reader<'row>) -> Result<Self::Borrowed<'row>, crate::Error> {
        row.bytes::<false>()
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut Retainer<'arena, T>,
    ) -> Result<Self::Borrowed<'arena>, crate::Error> {
        state.bytes(value)
    }
}

impl<R: Decode> Decode for Option<R> {
    type Description = Option<R::Description>;
    const N_COLS: usize = R::N_COLS;
    type Borrowed<'row> = Option<R::Borrowed<'row>>;

    fn borrow<'row>(row: &mut Reader<'row>) -> Result<Self::Borrowed<'row>, crate::Error> {
        row.present(R::N_COLS).map(R::borrow).transpose()
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut Retainer<'arena, T>,
    ) -> Result<Self::Borrowed<'arena>, crate::Error> {
        value.map(|value| R::retain(value, state)).transpose()
    }
}

cartel_gen::sqlite_rows!(A, B, C, D);

fn remaining(left: usize, bytes: usize) -> Result<usize, crate::Error> {
    left.checked_sub(bytes).ok_or(crate::Error::RowBytes {
        required: bytes,
        available: left,
    })
}

pub trait Owned: Decode {
    /// Subtract newly owned payload bytes before allocation. The collector accounts for its row slots.
    fn try_own(value: Self::Borrowed<'_>, bytes: &mut usize) -> Result<Self, crate::Error>;
}

impl<S: Scalar> Owned for S {
    fn try_own(value: Self, _: &mut usize) -> Result<Self, crate::Error> {
        Ok(value)
    }
}

fn charge(bytes: &mut usize, required: usize) -> Result<(), crate::Error> {
    *bytes = bytes
        .checked_sub(required)
        .ok_or(crate::Error::CollectValueBytes {
            required,
            available: *bytes,
        })?;
    Ok(())
}

impl Owned for String {
    fn try_own(value: &str, bytes: &mut usize) -> Result<Self, crate::Error> {
        charge(bytes, value.len())?;
        Global
            .try_string(value)
            .map_err(|error| crate::Error::Allocation(error.into()))
    }
}

impl Owned for Vec<u8> {
    fn try_own(value: &[u8], bytes: &mut usize) -> Result<Self, crate::Error> {
        charge(bytes, value.len())?;
        Global
            .try_copy(value)
            .map(Vec::from)
            .map_err(|error| crate::Error::Allocation(error.into()))
    }
}

impl<R: Owned> Owned for Option<R> {
    fn try_own(value: Self::Borrowed<'_>, bytes: &mut usize) -> Result<Self, crate::Error> {
        value.map(|value| R::try_own(value, bytes)).transpose()
    }
}

/// Exclusive retained-result backing issued by one connection.
pub struct Arena<'rows> {
    storage: array::raw::Region<'rows>,
}

impl<'rows> Arena<'rows> {
    pub(crate) fn new(conn: &'rows mut crate::Connection<'_, '_, '_, impl crate::Catalog>) -> Self {
        Self {
            storage: conn.rows(),
        }
    }

    pub fn reborrow(&mut self) -> Arena<'_> {
        Arena {
            storage: self.storage.reborrow(),
        }
    }

    pub(crate) fn retain<R: Decode>(
        self,
        value: R::Borrowed<'_>,
    ) -> Result<R::Borrowed<'rows>, crate::Error> {
        R::retain(value, &mut Retainer::<()>::new(self, 1)?)
    }
}
