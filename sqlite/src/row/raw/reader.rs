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

    pub(crate) fn new(
        stmt: &'row mut Prepared<'_>,
        capacity: num::NonZero<u32>,
        layout: usize,
    ) -> result::Result<Self, crate::Error> {
        let capacity = capacity.get() as usize;
        let Some(left) = capacity.checked_sub(layout) else {
            return Err(crate::Error::RowBytes {
                required: layout,
                available: capacity,
            });
        };
        Ok(Self {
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
    pub(super) fn take_nulls(&mut self, columns: usize) -> row::Presence {
        if columns == 0 {
            return row::Presence::Null;
        }
        let cached = self.kind;
        if self.kind() != row::Kind::Null {
            return row::Presence::Value;
        }
        let end = self.column + columns as i32;
        if cached.is_some()
            && let Some(known) = self.known
        {
            if i32::from(known.get()) < end {
                return row::Presence::Value;
            }
            self.skip_nulls(end);
            return row::Presence::Null;
        }
        for column in self.column + 1..end {
            let kind = unsafe { row::raw::kind(self.stmt, column) };
            if kind != row::Kind::Null {
                self.future = kind;
                self.known = num::NonZero::new(column as u16);
                return row::Presence::Value;
            }
        }
        self.column = end;
        self.kind = None;
        row::Presence::Null
    }

    pub(super) fn text(&mut self) -> result::Result<&'row str, crate::Error> {
        let kind = self.kind();
        if kind != row::Kind::Text {
            return Err(self.reject(kind, row::Class::Text));
        }
        let column = self.column;
        let value = self.read_text()?;
        self.advance(value.len())?;
        str::from_utf8(value).map_err(|error| crate::Error::ColumnUtf8 { column, error })
    }

    pub(super) fn blob(&mut self) -> result::Result<&'row [u8], crate::Error> {
        let kind = self.kind();
        if kind != row::Kind::Blob {
            return Err(self.reject(kind, row::Class::Blob));
        }
        let value = self.read_blob()?;
        self.advance(value.len())?;
        Ok(value)
    }

    fn reject(&mut self, actual: row::Kind, expected: row::Class) -> crate::Error {
        let column = self.column;
        let bytes = match actual {
            row::Kind::Null => {
                self.skip_nulls(column + 1);
                return crate::Error::ColumnType {
                    column,
                    expected,
                    actual,
                };
            }
            row::Kind::Integer => {
                self.read_integer();
                mem::size_of::<i64>()
            }
            row::Kind::Real => {
                self.read_real();
                mem::size_of::<f64>()
            }
            row::Kind::Text => match self.read_text() {
                Ok(value) => value.len(),
                Err(error) => return error,
            },
            row::Kind::Blob => match self.read_blob() {
                Ok(value) => value.len(),
                Err(error) => return error,
            },
        };
        match self.advance(bytes) {
            Ok(()) => crate::Error::ColumnType {
                column,
                expected,
                actual,
            },
            Err(error) => error,
        }
    }

    fn advance(&mut self, bytes: usize) -> result::Result<(), crate::Error> {
        let left = self.left;
        let Some(next) = left.checked_sub(bytes) else {
            return Err(crate::Error::RowBytes {
                required: bytes,
                available: left,
            });
        };
        self.left = next;
        self.column += 1;
        self.kind = None;
        Ok(())
    }

    fn read_integer(&self) -> i64 {
        // SAFETY: the current column is admitted and exclusively borrowed until this row ends.
        unsafe { libsqlite3_sys::sqlite3_column_int64(self.stmt.as_ptr(), self.column) }
    }

    fn read_real(&self) -> f64 {
        // SAFETY: the current column is admitted and exclusively borrowed until this row ends.
        unsafe { libsqlite3_sys::sqlite3_column_double(self.stmt.as_ptr(), self.column) }
    }

    fn read_text(&self) -> result::Result<&'row [u8], crate::Error> {
        // SAFETY: the admitted text column cannot be stepped or reset during the row borrow.
        unsafe { row::raw::text(self.stmt, self.column) }
    }

    fn read_blob(&self) -> result::Result<&'row [u8], crate::Error> {
        // SAFETY: the admitted blob column cannot be stepped or reset during the row borrow.
        unsafe { row::raw::blob(self.stmt, self.column) }
    }

    fn kind(&mut self) -> row::Kind {
        if let Some(kind) = self.kind {
            return kind;
        }
        let kind = unsafe { row::raw::kind(self.stmt, self.column) };
        self.kind = Some(kind);
        kind
    }

    fn skip_nulls(&mut self, column: i32) {
        self.column = column;
        if let Some(known) = self.known {
            let known = i32::from(known.get());
            if column < known {
                self.kind = Some(row::Kind::Null);
                return;
            }
            self.known = None;
            if column == known {
                self.kind = Some(self.future);
                return;
            }
        }
        self.kind = None;
    }
}

const _: () = Reader::LAYOUT;

// SAFETY: read consumes one admitted column and returns a scalar independent of the row.
unsafe impl<S: Scalar> row::raw::Decode for S {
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

trait Scalar: Copy {
    fn read(row: &mut Reader<'_>) -> result::Result<Self, crate::Error>;
}

impl Scalar for i64 {
    fn read(row: &mut Reader<'_>) -> result::Result<Self, crate::Error> {
        let kind = row.kind();
        if kind != row::Kind::Integer {
            return Err(row.reject(kind, row::Class::Integer));
        }
        let value = row.read_integer();
        row.advance(mem::size_of::<Self>())?;
        Ok(value)
    }
}

impl Scalar for i32 {
    fn read(row: &mut Reader<'_>) -> result::Result<Self, crate::Error> {
        let column = row.column;
        let value = i64::read(row)?;
        match Self::try_from(value) {
            Ok(number) => Ok(number),
            Err(_) => Err(crate::Error::ColumnI32 { column, value }),
        }
    }
}

impl Scalar for f64 {
    fn read(row: &mut Reader<'_>) -> result::Result<Self, crate::Error> {
        let value = match row.kind() {
            row::Kind::Integer => row.read_integer() as Self,
            row::Kind::Real => row.read_real(),
            kind => return Err(row.reject(kind, row::Class::Number)),
        };
        row.advance(mem::size_of::<Self>())?;
        Ok(value)
    }
}

impl Scalar for bool {
    fn read(row: &mut Reader<'_>) -> result::Result<Self, crate::Error> {
        Ok(i64::read(row)? != 0)
    }
}
