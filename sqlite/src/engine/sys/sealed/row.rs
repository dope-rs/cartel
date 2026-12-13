use crate::{
    api::exec::task,
    row::{Class, Kind},
    sys::{self, sealed::stmts},
};
use std::{marker::PhantomData, ptr::NonNull, slice};

pub(crate) struct Row<'row> {
    stmt: NonNull<libsqlite3_sys::sqlite3_stmt>,
    loan: PhantomData<&'row mut libsqlite3_sys::sqlite3_stmt>,
}

impl<'row> Row<'row> {
    pub(in crate::engine) fn admitted(current: task::Current<'row>) -> Self {
        Self {
            stmt: current.into_stmt(),
            loan: PhantomData,
        }
    }

    pub(super) fn first(
        stmt: &'row mut sys::Statement<&sys::Connection>,
        expected: Class,
    ) -> Result<Self, sys::Failure> {
        stmts::check_cols(stmt.columns(), 1)?;
        if let sys::Step::Done = sys::Step::try_from(stmt.step())? {
            return Err(crate::Error::QueryReturnedNoRows.into());
        }
        let row = Self {
            stmt: stmt.raw,
            loan: PhantomData,
        };
        let actual = row.kind(0);
        if !expected.is_match(actual) {
            return Err(crate::Error::ColumnType {
                column: 0,
                expected,
                actual,
            }
            .into());
        }
        Ok(row)
    }

    pub(crate) fn kind(&self, column: i32) -> Kind {
        match unsafe { libsqlite3_sys::sqlite3_column_type(self.stmt.as_ptr(), column) } {
            libsqlite3_sys::SQLITE_INTEGER => Kind::Integer,
            libsqlite3_sys::SQLITE_FLOAT => Kind::Real,
            libsqlite3_sys::SQLITE_TEXT => Kind::Text,
            libsqlite3_sys::SQLITE_BLOB => Kind::Blob,
            libsqlite3_sys::SQLITE_NULL => Kind::Null,
            _ => unreachable!("class"),
        }
    }

    pub(crate) fn integer(&self, column: i32) -> i64 {
        unsafe { libsqlite3_sys::sqlite3_column_int64(self.stmt.as_ptr(), column) }
    }

    pub(crate) fn real(&self, column: i32) -> f64 {
        unsafe { libsqlite3_sys::sqlite3_column_double(self.stmt.as_ptr(), column) }
    }

    pub(crate) fn bytes<const TEXT: bool>(&self, column: i32) -> Result<&'row [u8], crate::Error> {
        let stmt = self.stmt.as_ptr();
        let pointer = unsafe {
            if TEXT {
                libsqlite3_sys::sqlite3_column_text(stmt, column)
            } else {
                libsqlite3_sys::sqlite3_column_blob(stmt, column).cast()
            }
        };
        if pointer.is_null() {
            let code = sys::Code::new(unsafe {
                libsqlite3_sys::sqlite3_extended_errcode(libsqlite3_sys::sqlite3_db_handle(stmt))
            });
            if !TEXT && code.primary() != libsqlite3_sys::SQLITE_NOMEM {
                return Ok(&[]);
            }
            let action = if TEXT {
                sys::Action::ColumnText
            } else {
                sys::Action::ColumnBlob
            };
            return Err(crate::Error::Sqlite { action, code });
        }
        Ok(unsafe {
            let len = libsqlite3_sys::sqlite3_column_bytes(stmt, column);
            slice::from_raw_parts(pointer, len as usize)
        })
    }
}
