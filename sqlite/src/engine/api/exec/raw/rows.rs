use crate::{
    api::{exec, stmt},
    config, row,
};
use std::{mem, ptr};

pub trait Output: Sized {
    const COLUMNS: Option<usize>;
    type Row;
    type Input;
    type Result;

    fn start(input: Self::Input, config: &config::Config) -> Result<Self, crate::Error>;

    /// # Safety
    /// The statement is positioned on its admitted row. On error, the state may only be dropped.
    unsafe fn row(
        stmt: &mut stmt::Prepared<'_>,
        state: &mut Self,
        config: &config::Config,
    ) -> Result<(), crate::Error>;

    /// # Safety
    /// Every preceding row succeeded and the result state remains initialized.
    unsafe fn finish(self) -> Result<Self::Result, crate::Error>;
}

impl Output for exec::Command {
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

impl<R, const REQUIRED: bool> Output for exec::Value<R, REQUIRED>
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
        })
    }

    unsafe fn row(
        stmt: &mut stmt::Prepared<'_>,
        state: &mut Self,
        config: &config::Config,
    ) -> Result<(), crate::Error> {
        let value = borrow::<R>(stmt, config, &mut state.rows)?;
        if state.first.is_none() {
            state.first = Some(value);
        }
        Ok(())
    }

    unsafe fn finish(self) -> Result<Self::Result, crate::Error> {
        Required::<REQUIRED>::finish(self.first)
    }
}

impl<'rows, R: row::raw::Decode, const REQUIRED: bool> Output for exec::First<'rows, R, REQUIRED>
where
    Required<REQUIRED>: Cardinality<R::Borrowed<'rows>>,
{
    const COLUMNS: Option<usize> = Some(R::N_COLS);
    type Row = R;
    type Input = row::Arena<'rows>;
    type Result = <Required<REQUIRED> as Cardinality<R::Borrowed<'rows>>>::Result;

    fn start(arena: Self::Input, config: &config::Config) -> Result<Self, crate::Error> {
        Ok(Self {
            first: mem::MaybeUninit::new(exec::One::Unread(arena)),
            rows: config.scan_rows(),
        })
    }

    unsafe fn row(
        stmt: &mut stmt::Prepared<'_>,
        state: &mut Self,
        config: &config::Config,
    ) -> Result<(), crate::Error> {
        let value = borrow::<R>(stmt, config, &mut state.rows)?;
        // SAFETY: start or the preceding successful row initialized One. Errors never reenter it.
        let first = unsafe { state.first.assume_init_mut() };
        if let exec::One::Unread(arena) = first {
            // SAFETY: this is the sole original arena grant; no inner value is read after its move.
            let arena = unsafe { ptr::read(arena) };
            let mut retained = row::raw::Retainer::<()>::new(arena, 1)?;
            let value = R::retain(value, &mut retained)?;
            state.first.write(exec::One::Value(value));
        }
        Ok(())
    }

    unsafe fn finish(self) -> Result<Self::Result, crate::Error> {
        // SAFETY: the native owner calls finish only after successful rows or an empty result.
        let first = match unsafe { self.first.assume_init() } {
            exec::One::Unread(_) => None,
            exec::One::Value(value) => Some(value),
        };
        Required::<REQUIRED>::finish(first)
    }
}

impl<'rows, R: row::raw::Decode> Output for exec::Collect<'rows, R>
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
        })
    }

    unsafe fn row(
        stmt: &mut stmt::Prepared<'_>,
        state: &mut Self,
        config: &config::Config,
    ) -> Result<(), crate::Error> {
        let value = borrow::<R>(stmt, config, &mut state.rows)?;
        let retained = R::retain(value, &mut state.retained)?;
        state.retained.push(retained)
    }

    unsafe fn finish(self) -> Result<Self::Result, crate::Error> {
        Ok(self.retained.finish())
    }
}

fn borrow<'row, R: row::raw::Decode>(
    stmt: &'row mut stmt::Prepared<'_>,
    config: &config::Config,
    rows: &mut usize,
) -> Result<R::Borrowed<'row>, crate::Error> {
    let Some(left) = rows.checked_sub(1) else {
        return Err(crate::Error::ScanRows {
            capacity: config.scan_rows(),
        });
    };
    *rows = left;
    R::borrow(&mut row::raw::Reader::new(
        stmt,
        config.row_bytes().cast_unsigned(),
        mem::size_of::<R::Borrowed<'_>>(),
    )?)
}
