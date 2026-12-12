use crate::{
    Error,
    api::{exec, stmt::Prepared},
    config::Config,
    row,
};
use o3::alloc::VecExt as _;
use std::{convert::Infallible, marker::PhantomData, num::NonZero, task::Poll};

#[doc(hidden)]
pub trait Output: Sized {
    const FIRST: bool = false;
    const EOF: Poll<Self::Result> = Poll::Pending;
    type Row;
    type Scan: Scan<Self::Row>;
    type Input;
    type Result;
    fn start(input: Self::Input, config: &Config) -> Result<(Self, Self::Scan), Error>;
    fn push(
        &mut self,
        value: <Self::Scan as Scan<Self::Row>>::View<'_>,
        config: &Config,
    ) -> Result<(), Error>;
    fn finish(self, stmt: &Prepared<'_>) -> Result<Self::Result, Error>;
}

fn scan<O>(output: O, config: &Config) -> (O, usize) {
    (output, config.scan_rows())
}

pub trait Scan<R> {
    type View<'r>;
    const COLUMNS: Option<usize> = None;
    /// # Safety
    /// The statement is on a row whose column count has been admitted. SINGLE consumes only the first row.
    unsafe fn read<'r, const SINGLE: bool>(
        &mut self,
        _: &'r mut Prepared<'_>,
        _: &Config,
    ) -> Result<Self::View<'r>, Error> {
        Err(Error::UnexpectedRows {
            expected: 0,
            minimum: 1,
        })
    }
}

impl<R: row::raw::Decode> Scan<R> for usize {
    type View<'r> = R::Borrowed<'r>;
    const COLUMNS: Option<usize> = Some(R::N_COLS);

    unsafe fn read<'r, const SINGLE: bool>(
        &mut self,
        stmt: &'r mut Prepared<'_>,
        config: &Config,
    ) -> Result<Self::View<'r>, Error> {
        if !SINGLE {
            *self = self.checked_sub(1).ok_or(Error::ScanRows {
                capacity: config.scan_rows(),
            })?;
        }
        row::raw::Reader::read::<R>(stmt, config.row_bytes().cast_unsigned())
    }
}

pub(in crate::engine::api::exec) struct Borrow<R>(PhantomData<fn() -> R>);

impl<R: row::raw::Decode> Output for Borrow<R> {
    const EOF: Poll<()> = Poll::Ready(());
    type Row = R;
    type Scan = usize;
    type Input = ();
    type Result = ();
    fn start(_: (), config: &Config) -> Result<(Self, usize), Error> {
        Ok(scan(Self(PhantomData), config))
    }
    fn push(&mut self, _: R::Borrowed<'_>, _: &Config) -> Result<(), Error> {
        Ok(())
    }
    fn finish(self, _: &Prepared<'_>) -> Result<(), Error> {
        Ok(())
    }
}

pub trait Changes {
    fn read(stmt: &Prepared<'_>) -> Self;
}

impl Changes for () {
    fn read(_: &Prepared<'_>) -> Self {
        Self::default()
    }
}

impl Changes for u64 {
    fn read(stmt: &Prepared<'_>) -> Self {
        stmt.changes()
    }
}

impl<R> Scan<R> for () {
    type View<'r> = Infallible;
}

impl<R: Changes> Output for exec::Command<R> {
    type Row = R;
    type Scan = ();
    type Input = ();
    type Result = R;
    fn start(_: (), _: &Config) -> Result<(Self, Self::Scan), Error> {
        Ok((Self(PhantomData), ()))
    }
    fn push(&mut self, value: Infallible, _: &Config) -> Result<(), Error> {
        match value {}
    }
    fn finish(self, stmt: &Prepared<'_>) -> Result<R, Error> {
        Ok(R::read(stmt))
    }
}

pub struct Required<const YES: bool>;
pub trait Cardinality<T> {
    type Result;
    fn finish(value: Option<T>) -> Result<Self::Result, Error>;
}
impl<T> Cardinality<T> for Required<true> {
    type Result = T;
    fn finish(value: Option<T>) -> Result<T, Error> {
        value.ok_or(Error::QueryReturnedNoRows)
    }
}
impl<T> Cardinality<T> for Required<false> {
    type Result = Option<T>;
    fn finish(value: Option<T>) -> Result<Self::Result, Error> {
        Ok(value)
    }
}

impl<R: row::Owned, const REQUIRED: bool> Output for exec::Value<R, REQUIRED>
where
    Required<REQUIRED>: Cardinality<R>,
{
    const FIRST: bool = true;
    type Row = R;
    type Scan = usize;
    type Input = ();
    type Result = <Required<REQUIRED> as Cardinality<R>>::Result;
    fn start(_: (), config: &Config) -> Result<(Self, Self::Scan), Error> {
        Ok(scan(Self(None), config))
    }
    fn push(&mut self, value: R::Borrowed<'_>, config: &Config) -> Result<(), Error> {
        if self.0.is_none() {
            self.0 = Some(R::try_own(value, &mut config.result_bytes())?);
        }
        Ok(())
    }
    fn finish(self, _: &Prepared<'_>) -> Result<Self::Result, Error> {
        Required::<REQUIRED>::finish(self.0)
    }
}

impl<'r, R: row::raw::Decode, const REQUIRED: bool> Output for exec::First<'r, R, REQUIRED>
where
    Required<REQUIRED>: Cardinality<R::Borrowed<'r>>,
{
    const FIRST: bool = true;
    type Row = R;
    type Scan = usize;
    type Input = row::Arena<'r>;
    type Result = <Required<REQUIRED> as Cardinality<R::Borrowed<'r>>>::Result;
    fn start(arena: Self::Input, config: &Config) -> Result<(Self, Self::Scan), Error> {
        let output = Self {
            arena: Some(arena),
            value: None,
        };
        Ok(scan(output, config))
    }
    fn push(&mut self, value: R::Borrowed<'_>, _: &Config) -> Result<(), Error> {
        if let Some(arena) = self.arena.take() {
            self.value = Some(arena.retain::<R>(value)?);
        }
        Ok(())
    }
    fn finish(self, _: &Prepared<'_>) -> Result<Self::Result, Error> {
        Required::<REQUIRED>::finish(self.value)
    }
}

impl<'r, R: row::raw::Decode> Output for exec::Collect<'r, R>
where
    R::Borrowed<'r>: 'r,
{
    type Row = R;
    type Scan = usize;
    type Input = row::Arena<'r>;
    type Result = &'r [R::Borrowed<'r>];
    fn start(arena: Self::Input, config: &Config) -> Result<(Self, Self::Scan), Error> {
        let output = Self(row::raw::Retainer::new(arena, config.result_rows())?);
        Ok(scan(output, config))
    }
    fn push(&mut self, value: R::Borrowed<'_>, _: &Config) -> Result<(), Error> {
        let value = R::retain(value, &mut self.0)?;
        self.0.push(value)
    }
    fn finish(self, _: &Prepared<'_>) -> Result<Self::Result, Error> {
        Ok(self.0.finish())
    }
}

impl<R: row::Owned> Output for exec::All<R> {
    type Row = R;
    type Scan = usize;
    type Input = ();
    type Result = Vec<R>;
    fn start(_: (), config: &Config) -> Result<(Self, Self::Scan), Error> {
        let output = Self {
            values: Vec::new(),
            bytes: config.result_bytes(),
        };
        Ok(scan(output, config))
    }
    fn push(&mut self, value: R::Borrowed<'_>, config: &Config) -> Result<(), Error> {
        let len = self.values.len();
        let limit = config.result_rows();
        if len == limit {
            return Err(Error::CollectRows {
                required: len + 1,
                available: limit,
            });
        }
        let value = R::try_own(value, &mut self.bytes)?;
        let vacant = match self.values.vacant() {
            Some(vacant) => vacant,
            None => {
                let size = size_of::<R>();
                let slots = self.bytes.checked_div(size).unwrap_or(usize::MAX);
                let Some(extra) = NonZero::new(len.max(1).min(limit - len).min(slots)) else {
                    return Err(Error::CollectRowBytes {
                        required: size,
                        available: self.bytes,
                    });
                };
                let vacant = self
                    .values
                    .try_spare::<false>(extra)
                    .map_err(Error::Allocation)?;
                self.bytes -= extra.get() * size;
                vacant
            }
        };
        vacant.insert(value);
        Ok(())
    }
    fn finish(self, _: &Prepared<'_>) -> Result<Vec<R>, Error> {
        Ok(self.values)
    }
}
