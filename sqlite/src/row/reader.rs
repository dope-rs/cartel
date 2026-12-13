use std::{mem, num, result, str};

use crate::{row, sys};

pub struct Reader<'row> {
    row: sys::Row<'row>,
    left: usize,
    column: i32,
    kind: Option<row::Kind>,
    /// Positive, zero-based future column, found strictly after the current column.
    known: Option<num::NonZero<u16>>,
    future: row::Kind,
}

impl<'row> Reader<'row> {
    const LAYOUT: () =
        assert!(mem::size_of::<Self>() == 2 * mem::size_of::<usize>() + 2 * mem::size_of::<i32>());

    pub(crate) fn read<R: super::Decode>(
        row: sys::Row<'row>,
        capacity: num::NonZero<u32>,
    ) -> result::Result<R::Borrowed<'row>, crate::Error> {
        let left = super::remaining(capacity.get() as usize, size_of::<R::Borrowed<'row>>())?;
        R::borrow(&mut Self {
            row,
            left,
            column: 0,
            kind: None,
            known: None,
            future: row::Kind::Null,
        })
    }

    /// Rows admits Decode's span against the native u16 result count.
    /// A retained NULL kind carries its prefix to the next non-NULL column.
    /// An endpoint before the span end proves presence; ending at it promotes its kind.
    pub(super) fn present(&mut self, columns: usize) -> Option<&mut Self> {
        if columns == 0 {
            return None;
        }
        let cached = self.kind;
        if cached.is_none() {
            self.kind = Some(self.row.kind(self.column));
        }
        if self.kind != Some(row::Kind::Null) {
            return Some(self);
        }
        let end = self.column + columns as i32;
        if cached.is_some()
            && let Some(known) = self.known
        {
            let next = i32::from(known.get());
            if next < end {
                return Some(self);
            }
            self.column = end;
            if next == end {
                self.known = None;
                self.kind = Some(self.future);
            }
            return None;
        }
        for column in self.column + 1..end {
            let kind = self.row.kind(column);
            if kind != row::Kind::Null {
                self.future = kind;
                self.known = num::NonZero::new(column as u16);
                return Some(self);
            }
        }
        self.column = end;
        self.kind = None;
        None
    }

    pub(super) fn text(&mut self) -> result::Result<&'row str, crate::Error> {
        if let Err(mismatch) = self.require(row::Class::Text) {
            return self.reject(mismatch);
        }
        let column = self.column;
        let value = self.bytes::<true>()?;
        str::from_utf8(value).map_err(|error| crate::Error::ColumnUtf8 { column, error })
    }

    pub(super) fn blob(&mut self) -> Result<&'row [u8], crate::Error> {
        if let Err(mismatch) = self.require(row::Class::Blob) {
            return self.reject(mismatch);
        }
        self.bytes::<false>()
    }

    fn bytes<const TEXT: bool>(&mut self) -> Result<&'row [u8], crate::Error> {
        let value = self.row.bytes::<TEXT>(self.column)?;
        self.advance(value.len())?;
        Ok(value)
    }

    fn require(&mut self, expected: row::Class) -> Result<row::Kind, (row::Class, row::Kind)> {
        let actual = match self.kind {
            Some(kind) => {
                self.kind = None;
                kind
            }
            None => self.row.kind(self.column),
        };
        if !expected.is_match(actual) {
            return Err((expected, actual));
        }
        Ok(actual)
    }

    #[cold]
    fn reject<T>(&self, (expected, actual): (row::Class, row::Kind)) -> Result<T, crate::Error> {
        let column = self.column;
        let bytes = match actual {
            row::Kind::Null => 0,
            row::Kind::Integer | row::Kind::Real => mem::size_of::<i64>(),
            row::Kind::Text => self.row.bytes::<true>(column)?.len(),
            row::Kind::Blob => self.row.bytes::<false>(column)?.len(),
        };
        super::remaining(self.left, bytes)?;
        Err(crate::Error::ColumnType {
            column,
            expected,
            actual,
        })
    }

    fn advance(&mut self, bytes: usize) -> result::Result<i32, crate::Error> {
        self.left = super::remaining(self.left, bytes)?;
        let column = self.column;
        self.column += 1;
        Ok(column)
    }

    pub(super) fn integer<I: TryFrom<i64>, const SIGNED: bool>(
        &mut self,
    ) -> Result<I, crate::Error> {
        if let Err(mismatch) = self.require(row::Class::Integer) {
            return self.reject(mismatch);
        }
        let column = self.advance(mem::size_of::<i64>())?;
        let value = self.row.integer(column);
        match I::try_from(value) {
            Ok(integer) => Ok(integer),
            Err(_) => Err(crate::Error::ColumnInteger {
                column,
                value,
                signed: SIGNED,
                bits: mem::size_of::<I>() as u8 * 8,
            }),
        }
    }

    pub(super) fn real64(&mut self) -> result::Result<f64, crate::Error> {
        if let Err(mismatch) = self.require(row::Class::Number) {
            return self.reject(mismatch);
        }
        let column = self.advance(mem::size_of::<f64>())?;
        Ok(self.row.real(column))
    }

    pub(super) fn real32(&mut self) -> result::Result<f32, crate::Error> {
        let kind = match self.require(row::Class::Number) {
            Ok(kind) => kind,
            Err(mismatch) => return self.reject(mismatch),
        };
        let column = self.advance(mem::size_of::<f64>())?;
        Ok(if kind == row::Kind::Integer {
            self.row.integer(column) as f32
        } else {
            self.row.real(column) as f32
        })
    }
}

const _: () = Reader::LAYOUT;
