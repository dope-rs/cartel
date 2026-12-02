use super::reader::Presence;
use crate::row;
use std::{result, str};

/// # Safety
/// An allocation-free borrowed row consumes exactly `N_COLS` on success, at most `N_COLS` on every path.
/// Read only that span; retain must preserve every borrow in the supplied backing without allocating.
pub unsafe trait Decode: Sized {
    const N_COLS: usize;
    type Description;
    type Borrowed<'row>: Copy;

    fn borrow<'row>(
        row: &mut row::raw::Reader<'row>,
    ) -> result::Result<Self::Borrowed<'row>, crate::Error>;

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut row::raw::Retainer<'arena, T>,
    ) -> result::Result<Self::Borrowed<'arena>, crate::Error>;
}

trait Scalar: Copy + 'static {
    fn read(row: &mut row::raw::Reader<'_>) -> result::Result<Self, crate::Error>;
}

// SAFETY: read consumes one admitted column and returns a scalar independent of the row.
unsafe impl<S: Scalar> Decode for S {
    type Description = Self;
    const N_COLS: usize = 1;
    type Borrowed<'row> = Self;

    fn borrow<'row>(row: &mut row::raw::Reader<'row>) -> result::Result<Self, crate::Error> {
        S::read(row)
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self,
        _state: &mut row::raw::Retainer<'arena, T>,
    ) -> result::Result<Self, crate::Error> {
        Ok(value)
    }
}

impl Scalar for i32 {
    fn read(row: &mut row::raw::Reader<'_>) -> result::Result<Self, crate::Error> {
        let column = row.column();
        let value = row.integer()?;
        Self::try_from(value).map_err(|_| crate::Error::ColumnI32 { column, value })
    }
}

impl Scalar for i64 {
    fn read(row: &mut row::raw::Reader<'_>) -> result::Result<Self, crate::Error> {
        row.integer()
    }
}

impl Scalar for f64 {
    fn read(row: &mut row::raw::Reader<'_>) -> result::Result<Self, crate::Error> {
        row.number()
    }
}

impl Scalar for bool {
    fn read(row: &mut row::raw::Reader<'_>) -> result::Result<Self, crate::Error> {
        Ok(row.integer()? != 0)
    }
}

unsafe impl Decode for String {
    type Description = Self;
    const N_COLS: usize = 1;
    type Borrowed<'row> = &'row str;

    fn borrow<'row>(
        row: &mut row::raw::Reader<'row>,
    ) -> result::Result<Self::Borrowed<'row>, crate::Error> {
        let column = row.column();
        str::from_utf8(row.text()?).map_err(|error| crate::Error::ColumnUtf8 { column, error })
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut row::raw::Retainer<'arena, T>,
    ) -> result::Result<Self::Borrowed<'arena>, crate::Error> {
        state.text(value)
    }
}

unsafe impl Decode for Vec<u8> {
    type Description = Self;
    const N_COLS: usize = 1;
    type Borrowed<'row> = &'row [u8];

    fn borrow<'row>(
        row: &mut row::raw::Reader<'row>,
    ) -> result::Result<Self::Borrowed<'row>, crate::Error> {
        row.blob()
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut row::raw::Retainer<'arena, T>,
    ) -> result::Result<Self::Borrowed<'arena>, crate::Error> {
        state.bytes(value)
    }
}

unsafe impl<R: Decode> Decode for Option<R> {
    type Description = Option<R::Description>;
    const N_COLS: usize = R::N_COLS;
    type Borrowed<'row> = Option<R::Borrowed<'row>>;

    fn borrow<'row>(
        row: &mut row::raw::Reader<'row>,
    ) -> result::Result<Self::Borrowed<'row>, crate::Error> {
        match row.take_nulls(R::N_COLS) {
            Presence::Null => Ok(None),
            Presence::Value => R::borrow(row).map(Some),
        }
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut row::raw::Retainer<'arena, T>,
    ) -> result::Result<Self::Borrowed<'arena>, crate::Error> {
        match value {
            Some(value) => R::retain(value, state).map(Some),
            None => Ok(None),
        }
    }
}

unsafe impl<A: Decode, B: Decode> Decode for (A, B) {
    type Description = (A::Description, B::Description);
    const N_COLS: usize = A::N_COLS + B::N_COLS;
    type Borrowed<'row> = (A::Borrowed<'row>, B::Borrowed<'row>);

    fn borrow<'row>(
        row: &mut row::raw::Reader<'row>,
    ) -> result::Result<Self::Borrowed<'row>, crate::Error> {
        Ok((A::borrow(row)?, B::borrow(row)?))
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut row::raw::Retainer<'arena, T>,
    ) -> result::Result<Self::Borrowed<'arena>, crate::Error> {
        Ok((
            A::retain::<T>(value.0, state)?,
            B::retain::<T>(value.1, state)?,
        ))
    }
}

unsafe impl<A: Decode, B: Decode, C: Decode> Decode for (A, B, C) {
    type Description = (A::Description, B::Description, C::Description);
    const N_COLS: usize = A::N_COLS + B::N_COLS + C::N_COLS;
    type Borrowed<'row> = (A::Borrowed<'row>, B::Borrowed<'row>, C::Borrowed<'row>);

    fn borrow<'row>(
        row: &mut row::raw::Reader<'row>,
    ) -> result::Result<Self::Borrowed<'row>, crate::Error> {
        Ok((A::borrow(row)?, B::borrow(row)?, C::borrow(row)?))
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut row::raw::Retainer<'arena, T>,
    ) -> result::Result<Self::Borrowed<'arena>, crate::Error> {
        Ok((
            A::retain::<T>(value.0, state)?,
            B::retain::<T>(value.1, state)?,
            C::retain::<T>(value.2, state)?,
        ))
    }
}

unsafe impl<A: Decode, B: Decode, C: Decode, D: Decode> Decode for (A, B, C, D) {
    type Description = (
        A::Description,
        B::Description,
        C::Description,
        D::Description,
    );
    const N_COLS: usize = A::N_COLS + B::N_COLS + C::N_COLS + D::N_COLS;
    type Borrowed<'row> = (
        A::Borrowed<'row>,
        B::Borrowed<'row>,
        C::Borrowed<'row>,
        D::Borrowed<'row>,
    );

    fn borrow<'row>(
        row: &mut row::raw::Reader<'row>,
    ) -> result::Result<Self::Borrowed<'row>, crate::Error> {
        Ok((
            A::borrow(row)?,
            B::borrow(row)?,
            C::borrow(row)?,
            D::borrow(row)?,
        ))
    }

    fn retain<'source, 'arena, T: Copy + 'arena>(
        value: Self::Borrowed<'source>,
        state: &mut row::raw::Retainer<'arena, T>,
    ) -> result::Result<Self::Borrowed<'arena>, crate::Error> {
        Ok((
            A::retain::<T>(value.0, state)?,
            B::retain::<T>(value.1, state)?,
            C::retain::<T>(value.2, state)?,
            D::retain::<T>(value.3, state)?,
        ))
    }
}
