use std::{marker, mem, num, ptr, result, str};

use crate::{api::stmt::Prepared, row};

pub struct Reader<'row> {
    stmt: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>,
    left: usize,
    column: i32,
    kind: Option<row::Kind>,
    /// Positive, zero-based future column, found strictly after the current column.
    known: Option<num::NonZero<u16>>,
    future: row::Kind,
    marker: marker::PhantomData<&'row mut libsqlite3_sys::sqlite3_stmt>,
}

impl<'row> Reader<'row> {
    const LAYOUT: () =
        assert!(mem::size_of::<Self>() == 2 * mem::size_of::<usize>() + 2 * mem::size_of::<i32>());

    pub(crate) fn read<R: super::Decode>(
        stmt: &'row mut Prepared<'_>,
        capacity: num::NonZero<u32>,
    ) -> result::Result<R::Borrowed<'row>, crate::Error> {
        let left = super::remaining(capacity.get() as usize, size_of::<R::Borrowed<'row>>())?;
        R::borrow(&mut Self {
            stmt: stmt.as_non_null(),
            left,
            column: 0,
            kind: None,
            known: None,
            future: row::Kind::Null,
            marker: marker::PhantomData,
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
        if self.kind() != row::Kind::Null {
            return Some(self);
        }
        let end = self.column + columns as i32;
        if cached.is_some()
            && let Some(known) = self.known
        {
            if i32::from(known.get()) < end {
                return Some(self);
            }
            self.skip_nulls(end);
            return None;
        }
        for column in self.column + 1..end {
            let kind = self.peek(column);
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
        let column = self.column;
        let value = self.bytes::<true>()?;
        str::from_utf8(value).map_err(|error| crate::Error::ColumnUtf8 { column, error })
    }

    pub(super) fn bytes<const TEXT: bool>(&mut self) -> Result<&'row [u8], crate::Error> {
        let expected = if TEXT {
            row::Class::Text
        } else {
            row::Class::Blob
        };
        let kind = self.kind();
        if !expected.is_match(kind) {
            return Err(self.reject(kind, expected));
        }
        self.read_bytes::<TEXT>()
    }

    fn reject(&mut self, actual: row::Kind, expected: row::Class) -> crate::Error {
        let column = self.column;
        let charged = match actual {
            row::Kind::Null => {
                self.skip_nulls(column + 1);
                Ok(())
            }
            row::Kind::Integer | row::Kind::Real => self.advance(mem::size_of::<i64>()).map(drop),
            row::Kind::Text => self.read_bytes::<true>().map(drop),
            row::Kind::Blob => self.read_bytes::<false>().map(drop),
        };
        charged.err().unwrap_or(crate::Error::ColumnType {
            column,
            expected,
            actual,
        })
    }

    fn advance(&mut self, bytes: usize) -> result::Result<i32, crate::Error> {
        self.left = super::remaining(self.left, bytes)?;
        let column = self.column;
        self.column += 1;
        self.kind = None;
        Ok(column)
    }

    fn read_integer(&self, column: i32) -> i64 {
        // SAFETY: the scalar admitted this column of the exclusively borrowed native row.
        unsafe { libsqlite3_sys::sqlite3_column_int64(self.stmt.as_ptr(), column) }
    }

    pub(super) fn integer<I: TryFrom<i64>, const SIGNED: bool>(
        &mut self,
    ) -> Result<I, crate::Error> {
        let kind = self.kind();
        if kind != row::Kind::Integer {
            return Err(self.reject(kind, row::Class::Integer));
        }
        let column = self.advance(mem::size_of::<i64>())?;
        let value = self.read_integer(column);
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

    fn read_real(&self, column: i32) -> f64 {
        // SAFETY: the scalar admitted this column of the exclusively borrowed native row.
        unsafe { libsqlite3_sys::sqlite3_column_double(self.stmt.as_ptr(), column) }
    }

    fn read_bytes<const TEXT: bool>(&mut self) -> result::Result<&'row [u8], crate::Error> {
        // SAFETY: callers matched this column's native kind and the row borrow prevents step/reset.
        let value = unsafe { row::raw::bytes::<TEXT>(self.stmt, self.column)? };
        self.advance(value.len())?;
        Ok(value)
    }

    fn kind(&mut self) -> row::Kind {
        if let Some(kind) = self.kind {
            return kind;
        }
        let kind = self.peek(self.column);
        self.kind = Some(kind);
        kind
    }

    fn peek(&self, column: i32) -> row::Kind {
        // SAFETY: Decode keeps this column within the admitted span of the exclusively borrowed native row.
        unsafe { row::raw::kind(self.stmt, column) }
    }

    fn skip_nulls(&mut self, column: i32) {
        self.column = column;
        match self.known {
            Some(known) if column == i32::from(known.get()) => {
                self.known = None;
                self.kind = Some(self.future);
            }
            None => self.kind = None,
            Some(_) => {}
        }
    }
}

const _: () = Reader::LAYOUT;

// SAFETY: Scalar admits the consumed span and returns a Copy value independent of the row.
unsafe impl<S: row::raw::Scalar> row::raw::Decode for S {
    type Description = S::Description;
    const N_COLS: usize = S::N_COLS;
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

// SAFETY: read admits and consumes one native numeric value.
unsafe impl row::raw::Scalar for f64 {
    type Description = Self;

    fn read(row: &mut Reader<'_>) -> result::Result<Self, crate::Error> {
        let kind = row.kind();
        if !row::Class::Number.is_match(kind) {
            return Err(row.reject(kind, row::Class::Number));
        }
        let column = row.advance(mem::size_of::<f64>())?;
        Ok(row.read_real(column))
    }
}

// SAFETY: read admits and consumes one native numeric value.
unsafe impl row::raw::Scalar for f32 {
    type Description = Self;

    fn read(row: &mut Reader<'_>) -> result::Result<Self, crate::Error> {
        let kind = row.kind();
        if !row::Class::Number.is_match(kind) {
            return Err(row.reject(kind, row::Class::Number));
        }
        let column = row.advance(mem::size_of::<f64>())?;
        Ok(if kind == row::Kind::Integer {
            row.read_integer(column) as Self
        } else {
            row.read_real(column) as Self
        })
    }
}

// SAFETY: the i64 scalar consumes one native integer.
unsafe impl row::raw::Scalar for bool {
    type Description = Self;

    fn read(row: &mut Reader<'_>) -> result::Result<Self, crate::Error> {
        Ok(row.integer::<i64, true>()? != 0)
    }
}
