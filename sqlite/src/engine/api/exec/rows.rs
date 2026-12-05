use crate::{
    api::{exec, stmt},
    config, row,
};
use std::{mem, num, ptr};

pub struct Command;

impl exec::raw::Output for Command {
    const COLUMNS: Option<usize> = None;
    type Row = ();
    type Input = ();
    type Result = ();

    fn start(_: (), _: &config::Config) -> Result<Self, crate::Error> {
        Ok(Self)
    }

    unsafe fn row(
        _: &mut stmt::Prepared<'_>,
        _: &mut Self,
        _: &config::Config,
    ) -> Result<(), crate::Error> {
        Err(crate::Error::UnexpectedRows {
            expected: 0,
            minimum: 1,
        })
    }

    unsafe fn finish(self) -> Result<(), crate::Error> {
        Ok(())
    }
}

pub struct Required<const YES: bool>;

pub trait Cardinality<T> {
    type Result;
    fn finish(value: Option<T>) -> Result<Self::Result, crate::Error>;
}

impl<T> Cardinality<T> for Required<true> {
    type Result = T;
    fn finish(value: Option<T>) -> Result<T, crate::Error> {
        value.ok_or(crate::Error::QueryReturnedNoRows)
    }
}

impl<T> Cardinality<T> for Required<false> {
    type Result = Option<T>;
    fn finish(value: Option<T>) -> Result<Self::Result, crate::Error> {
        Ok(value)
    }
}

pub struct Value<R, const REQUIRED: bool = true> {
    first: Option<R>,
    rows: usize,
    bytes: num::NonZero<u32>,
}

impl<R, const REQUIRED: bool> exec::raw::Output for Value<R, REQUIRED>
where
    R: Copy + for<'row> row::raw::Decode<Borrowed<'row> = R>,
    Required<REQUIRED>: Cardinality<R>,
{
    const COLUMNS: Option<usize> = Some(R::N_COLS);
    type Row = R;
    type Input = ();
    type Result = <Required<REQUIRED> as Cardinality<R>>::Result;

    fn start(_: (), config: &config::Config) -> Result<Self, crate::Error> {
        Ok(Self {
            first: None,
            rows: config.scan_rows(),
            bytes: config.row_bytes().cast_unsigned(),
        })
    }

    unsafe fn row(
        stmt: &mut stmt::Prepared<'_>,
        state: &mut Self,
        config: &config::Config,
    ) -> Result<(), crate::Error> {
        let mut reader = reader::<R>(stmt, config, &mut state.rows, state.bytes)?;
        let value = R::borrow(&mut reader)?;
        if state.first.is_none() {
            state.first = Some(value);
        }
        Ok(())
    }

    unsafe fn finish(self) -> Result<Self::Result, crate::Error> {
        Required::<REQUIRED>::finish(self.first)
    }
}

enum One<'rows, T: Copy> {
    Unread(row::Arena<'rows>),
    Value(T),
}

pub struct First<'rows, R: row::raw::Decode, const REQUIRED: bool = true> {
    first: mem::MaybeUninit<One<'rows, R::Borrowed<'rows>>>,
    rows: usize,
    bytes: num::NonZero<u32>,
}

impl<'rows, R: row::raw::Decode, const REQUIRED: bool> exec::raw::Output
    for First<'rows, R, REQUIRED>
where
    Required<REQUIRED>: Cardinality<R::Borrowed<'rows>>,
{
    const COLUMNS: Option<usize> = Some(R::N_COLS);
    type Row = R;
    type Input = row::Arena<'rows>;
    type Result = <Required<REQUIRED> as Cardinality<R::Borrowed<'rows>>>::Result;

    fn start(arena: Self::Input, config: &config::Config) -> Result<Self, crate::Error> {
        Ok(Self {
            first: mem::MaybeUninit::new(One::Unread(arena)),
            rows: config.scan_rows(),
            bytes: config.row_bytes().cast_unsigned(),
        })
    }

    unsafe fn row(
        stmt: &mut stmt::Prepared<'_>,
        state: &mut Self,
        config: &config::Config,
    ) -> Result<(), crate::Error> {
        let mut reader = reader::<R>(stmt, config, &mut state.rows, state.bytes)?;
        let value = R::borrow(&mut reader)?;
        // SAFETY: start or the preceding successful row initialized One. Errors never reenter it.
        let first = unsafe { state.first.assume_init_mut() };
        if let One::Unread(arena) = first {
            // SAFETY: this is the sole original arena grant; no inner value is read after its move.
            let arena = unsafe { ptr::read(arena) };
            let mut retained = row::raw::Retainer::<()>::new(arena, 1)?;
            let value = R::retain(value, &mut retained)?;
            state.first.write(One::Value(value));
        }
        Ok(())
    }

    unsafe fn finish(self) -> Result<Self::Result, crate::Error> {
        // SAFETY: the native owner calls finish only after successful rows or an empty result.
        let first = match unsafe { self.first.assume_init() } {
            One::Unread(_) => None,
            One::Value(value) => Some(value),
        };
        Required::<REQUIRED>::finish(first)
    }
}

pub struct Collect<'rows, R: row::raw::Decode> {
    retained: row::raw::Retainer<'rows, R::Borrowed<'rows>>,
    rows: usize,
    bytes: num::NonZero<u32>,
}

impl<'rows, R: row::raw::Decode> exec::raw::Output for Collect<'rows, R>
where
    R::Borrowed<'rows>: 'rows,
{
    const COLUMNS: Option<usize> = Some(R::N_COLS);
    type Row = R;
    type Input = row::Arena<'rows>;
    type Result = &'rows [R::Borrowed<'rows>];

    fn start(arena: Self::Input, config: &config::Config) -> Result<Self, crate::Error> {
        Ok(Self {
            retained: row::raw::Retainer::new(arena, config.result_rows())?,
            rows: config.scan_rows(),
            bytes: config.row_bytes().cast_unsigned(),
        })
    }

    unsafe fn row(
        stmt: &mut stmt::Prepared<'_>,
        state: &mut Self,
        config: &config::Config,
    ) -> Result<(), crate::Error> {
        let mut reader = reader::<R>(stmt, config, &mut state.rows, state.bytes)?;
        let value = R::borrow(&mut reader)?;
        let retained = R::retain(value, &mut state.retained)?;
        state.retained.push(retained)
    }

    unsafe fn finish(self) -> Result<Self::Result, crate::Error> {
        Ok(self.retained.finish())
    }
}

fn reader<'row, R: row::raw::Decode>(
    stmt: &'row mut stmt::Prepared<'_>,
    config: &config::Config,
    rows: &mut usize,
    bytes: num::NonZero<u32>,
) -> Result<row::raw::Reader<'row>, crate::Error> {
    let Some(left) = rows.checked_sub(1) else {
        return Err(crate::Error::ScanRows {
            capacity: config.scan_rows(),
        });
    };
    *rows = left;
    row::raw::Reader::new(stmt, bytes, mem::size_of::<R::Borrowed<'_>>())
}
