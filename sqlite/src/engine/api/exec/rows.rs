use crate::{api, catalogs, config, row};
use api::{exec, stmt};
use std::{marker, mem, num};

#[repr(transparent)]
pub(crate) struct Rows<R, Q, C>(pub(super) C, marker::PhantomData<fn() -> (R, Q)>);

impl<R, Q, C> Rows<R, Q, C> {
    pub(crate) const fn new(policy: C) -> Self {
        Self(policy, marker::PhantomData)
    }
}

impl<I: catalogs::HasQuery<Q>, R: row::raw::Decode, Q: catalogs::TypedQuery, C>
    exec::Columns<catalogs::Statement<I, Q>> for Rows<R, Q, C>
{
    fn columns<const CURRENT: bool>(statement: &stmt::Prepared<'_>) -> Result<(), crate::Error> {
        statement.check_columns::<CURRENT>(R::N_COLS, Q::ENTRY.columns)
    }
}

pub(crate) type Scan<S> = (S, usize, num::NonZero<u32>);

pub(super) fn limits(config: &config::Config) -> (usize, num::NonZero<u32>) {
    (config.scan_rows(), config.row_bytes().cast_unsigned())
}

pub(super) fn reader<'row, R: row::raw::Decode>(
    statement: &'row mut stmt::Prepared<'_>,
    config: &config::Config,
    remaining: &mut usize,
    bytes: num::NonZero<u32>,
) -> Result<row::raw::Reader<'row>, crate::Error> {
    let Some(left) = remaining.checked_sub(1) else {
        let capacity = config.scan_rows();
        return Err(crate::Error::ScanRows { capacity });
    };
    *remaining = left;
    row::raw::Reader::new(statement, bytes, mem::size_of::<R::Borrowed<'_>>())
}
