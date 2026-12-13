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

    pub(super) fn integer<I: TryFrom<i64>, const SIGNED: bool>(
        &mut self,
    ) -> Result<I, crate::Error> {
        let kind = self.kind();
        if kind != row::Kind::Integer {
            return Err(self.reject(kind, row::Class::Integer));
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

    fn number(&mut self) -> result::Result<(i32, row::Kind), crate::Error> {
        let kind = self.kind();
        if !row::Class::Number.is_match(kind) {
            return Err(self.reject(kind, row::Class::Number));
        }
        Ok((self.advance(mem::size_of::<f64>())?, kind))
    }

    pub(super) fn real64(&mut self) -> result::Result<f64, crate::Error> {
        let (column, _) = self.number()?;
        Ok(self.row.real(column))
    }

    pub(super) fn real32(&mut self) -> result::Result<f32, crate::Error> {
        let (column, kind) = self.number()?;
        Ok(if kind == row::Kind::Integer {
            self.row.integer(column) as f32
        } else {
            self.row.real(column) as f32
        })
    }

    fn read_bytes<const TEXT: bool>(&mut self) -> result::Result<&'row [u8], crate::Error> {
        let value = self.row.bytes::<TEXT>(self.column)?;
        self.advance(value.len())?;
        Ok(value)
    }

    fn kind(&mut self) -> row::Kind {
        if let Some(kind) = self.kind {
            return kind;
        }
        let kind = self.row.kind(self.column);
        self.kind = Some(kind);
        kind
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
