use crate::{db::run::cursor, row};
use o3::data::bytes::write;
use std::{cell, marker};

/// the rows of a read as SQLite gives them, each lent until the next one
pub struct Rows<'l, T> {
    cursor: cell::Cell<Option<cursor::Cursor<T>>>,
    loan: marker::PhantomData<&'l mut dope_fiber::Frame>,
}

impl<T> From<cursor::Cursor<T>> for Rows<'_, T> {
    fn from(cursor: cursor::Cursor<T>) -> Self {
        Self {
            cursor: cell::Cell::new(Some(cursor)),
            loan: marker::PhantomData,
        }
    }
}

impl<T: row::Read> Rows<'_, T> {
    pub fn next<'r>(&'r mut self) -> Option<Result<T::View<'r>, crate::Error>> {
        self.cursor.get_mut().as_mut()?.next()
    }

    #[doc(hidden)]
    pub const fn is_same<B: row::Read>() -> bool {
        const {
            use crate::row::{Part, column::is_same};
            is_same(&T::Parts::COLUMNS, &B::Parts::COLUMNS)
        }
    }
}

impl<T: row::Read> write::Records for Rows<'_, T> {
    type Row<'r> = T::View<'r>;
    type Error = crate::Error;
    type Walk<'a>
        = Result<cursor::Cursor<T>, Option<crate::Error>>
    where
        Self: 'a;

    fn walk(&self) -> Self::Walk<'_> {
        self.cursor.take().ok_or(Some(crate::Error::Closed))
    }

    fn least(&self) -> usize {
        0
    }

    fn next<'r>(
        walk: &'r mut Result<cursor::Cursor<T>, Option<crate::Error>>,
    ) -> Option<Result<Self::Row<'r>, crate::Error>> {
        match walk {
            Ok(cursor) => cursor.next(),
            Err(error) => error.take().map(Err),
        }
    }
}
