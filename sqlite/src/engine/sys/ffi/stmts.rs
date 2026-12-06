use crate::{
    api::{Static, work::Work},
    open::journal,
    row, sys,
};
use std::{cell, marker::PhantomData, mem, ptr};
use sys::sql::PrepareError;

/// Owns one live native statement, tied to the database that prepared it.
pub(crate) struct Statement<'db> {
    raw: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>,
    database: PhantomData<&'db sys::ffi::Connection>,
}

impl<'db> Statement<'db> {
    pub(crate) fn prepare(
        db: &'db sys::ffi::Connection,
        work: &Work,
        sql: sys::Sql<'_>,
        flags: u32,
    ) -> Result<Self, PrepareError> {
        let bytes = sql.bytes();
        let mut stmt = ptr::null_mut();
        let mut tail = ptr::null();
        // SAFETY: Sql admits this length for the live input and both outputs are writable.
        let code = unsafe {
            libsqlite3_sys::sqlite3_prepare_v3(
                db.as_ptr(),
                bytes.as_ptr().cast(),
                bytes.len() as i32,
                flags,
                &mut stmt,
                &mut tail,
            )
        };
        if code != libsqlite3_sys::SQLITE_OK {
            return Err(PrepareError::Native(db.failure(sys::Action::Prepare, code)));
        }
        let Some(raw) = ptr::NonNull::new(stmt) else {
            return Err(PrepareError::Missing(bytes.len() as u32));
        };
        let stmt = Self {
            raw,
            database: PhantomData,
        };
        // SAFETY: SQLite returned a tail within these same input bytes or one past their end.
        let (offset, suffix) = unsafe {
            let offset = tail.cast::<u8>().offset_from_unsigned(bytes.as_ptr());
            (offset, bytes.get_unchecked(offset..))
        };
        if let Some(extra) = suffix.iter().position(|byte| !byte.is_ascii_whitespace()) {
            stmt.retire(work);
            return Err(PrepareError::Tail((offset + extra) as u32));
        }
        Ok(stmt)
    }

    pub(crate) const fn as_non_null(&self) -> ptr::NonNull<libsqlite3_sys::sqlite3_stmt> {
        self.raw
    }

    pub(crate) fn binder(&mut self, bytes: usize) -> Binder<'_> {
        Binder {
            statement: self.raw,
            remaining: bytes,
            loan: PhantomData,
        }
    }

    pub(crate) fn transaction(&self) -> sys::Tx {
        transaction(self.raw)
    }

    pub(crate) fn shape(&self, params: usize, columns: usize) -> Result<(u32, u32), crate::Error> {
        let actual =
            unsafe { libsqlite3_sys::sqlite3_bind_parameter_count(self.raw.as_ptr()) } as u32;
        if params != usize::MAX && actual as usize != params {
            return Err(crate::Error::ParameterCount {
                expected: params,
                actual: actual as usize,
            });
        }
        Ok((actual, self.check_cols(columns)?))
    }

    pub(crate) fn columns(&self) -> u32 {
        unsafe { libsqlite3_sys::sqlite3_column_count(self.raw.as_ptr()) as u32 }
    }

    fn check_cols(&self, expected: usize) -> Result<u32, crate::Error> {
        let actual = self.columns();
        if expected != usize::MAX && actual as usize != expected {
            return Err(crate::Error::ColumnCount {
                expected,
                actual: actual as usize,
            });
        }
        Ok(actual)
    }

    /// Samples the native VM footprint before binding or stepping.
    pub(crate) fn bytes(&self) -> usize {
        unsafe {
            libsqlite3_sys::sqlite3_stmt_status(
                self.raw.as_ptr(),
                libsqlite3_sys::SQLITE_STMTSTATUS_MEMUSED,
                0,
            ) as usize
        }
    }

    pub(crate) fn step(&mut self) -> Result<sys::Step, sys::Code> {
        sys::Step::try_from(unsafe { libsqlite3_sys::sqlite3_step(self.raw.as_ptr()) })
    }

    pub(crate) fn reset(&mut self) -> i32 {
        unsafe { libsqlite3_sys::sqlite3_reset(self.raw.as_ptr()) }
    }

    pub(crate) fn clear(&mut self) {
        // SAFETY: the live, nonnull statement passes the native clear admission.
        unsafe { libsqlite3_sys::sqlite3_clear_bindings(self.raw.as_ptr()) };
    }

    fn first(&mut self, expected: row::Class) -> Result<(), sys::Failure> {
        self.check_cols(1)?;
        match self.step() {
            Ok(sys::Step::Row) => {}
            Ok(sys::Step::Done) => return Err(crate::Error::QueryReturnedNoRows.into()),
            Err(code) => return Err(sys::Fault::new(sys::Action::Step, code).into()),
        }
        // SAFETY: this statement is on a row with the admitted single column.
        let actual = unsafe { row::raw::kind(self.raw, 0) };
        if !expected.is_match(actual) {
            return Err(crate::Error::ColumnType {
                column: 0,
                expected,
                actual,
            }
            .into());
        }
        Ok(())
    }

    pub(super) fn integer(&mut self) -> Result<i64, sys::Failure> {
        self.first(row::Class::Integer)?;
        Ok(unsafe { libsqlite3_sys::sqlite3_column_int64(self.raw.as_ptr(), 0) })
    }

    pub(super) fn journal(&mut self) -> Result<journal::Mode, sys::Failure> {
        self.first(row::Class::Text)?;
        // SAFETY: this is the admitted UTF-8 column of the current, exclusively held row.
        let bytes = unsafe { row::raw::text(self.raw, 0) }?;
        if bytes.eq_ignore_ascii_case(b"delete") {
            Ok(journal::Mode::Delete)
        } else if bytes.eq_ignore_ascii_case(b"truncate") {
            Ok(journal::Mode::Truncate)
        } else if bytes.eq_ignore_ascii_case(b"persist") {
            Ok(journal::Mode::Persist)
        } else if bytes.eq_ignore_ascii_case(b"memory") {
            Ok(journal::Mode::Memory)
        } else if bytes.eq_ignore_ascii_case(b"wal") {
            Ok(journal::Mode::Wal)
        } else if bytes.eq_ignore_ascii_case(b"off") {
            Ok(journal::Mode::Off)
        } else {
            Err(crate::Error::JournalMode.into())
        }
    }

    pub(in crate::engine::sys) fn finalize(self) -> Option<sys::Finalized> {
        let code = unsafe { libsqlite3_sys::sqlite3_finalize(self.raw.as_ptr()) };
        if code == libsqlite3_sys::SQLITE_OK {
            None
        } else {
            Some(sys::Finalized(sys::Fault::new(
                sys::Action::Finalize,
                sys::Code::new(code),
            )))
        }
    }

    pub(crate) fn retire(self, work: &Work) {
        if let Some(fault) = self.finalize() {
            work.health.finalized(fault);
        }
    }
}

pub(crate) struct Ending(cell::Cell<Option<ptr::NonNull<libsqlite3_sys::sqlite3_stmt>>>);

impl Ending {
    pub(crate) const fn new() -> Self {
        Self(cell::Cell::new(None))
    }

    pub(in crate::engine) fn step(&self, stmt: &mut Statement<'_>) -> Result<sys::Step, sys::Code> {
        self.0.set(Some(stmt.raw));
        let result = stmt.step();
        self.0.set(None);
        result
    }

    pub(in crate::engine) fn is_active(&self) -> bool {
        self.0.get().is_some()
    }

    pub(in crate::engine) fn is_finished(&self) -> bool {
        self.0.get().is_some_and(|stmt| {
            // SAFETY: the exclusive synchronous control step retains this statement and its database.
            (unsafe { libsqlite3_sys::sqlite3_stmt_busy(stmt.as_ptr()) == 0 })
                && matches!(transaction(stmt), sys::Tx::Idle)
        })
    }
}

fn transaction(stmt: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>) -> sys::Tx {
    let db = unsafe { libsqlite3_sys::sqlite3_db_handle(stmt.as_ptr()) };
    match unsafe { libsqlite3_sys::sqlite3_get_autocommit(db) } {
        0 => sys::Tx::Active,
        _ => sys::Tx::Idle,
    }
}

pub struct Binder<'statement> {
    statement: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>,
    remaining: usize,
    loan: PhantomData<&'statement mut libsqlite3_sys::sqlite3_stmt>,
}

impl Binder<'_> {
    pub(crate) fn bind_null(&mut self, index: i32) -> Result<(), crate::Error> {
        let code = unsafe { libsqlite3_sys::sqlite3_bind_null(self.statement.as_ptr(), index) };
        self.result(sys::Action::BindNull, code)
    }

    pub(crate) fn bind_integer(&mut self, index: i32, value: i64) -> Result<(), crate::Error> {
        self.consume(mem::size_of::<i64>())?;
        let code =
            unsafe { libsqlite3_sys::sqlite3_bind_int64(self.statement.as_ptr(), index, value) };
        self.result(sys::Action::BindInteger, code)
    }

    pub(crate) fn bind_real(&mut self, index: i32, value: f64) -> Result<(), crate::Error> {
        self.consume(mem::size_of::<f64>())?;
        let code =
            unsafe { libsqlite3_sys::sqlite3_bind_double(self.statement.as_ptr(), index, value) };
        self.result(sys::Action::BindReal, code)
    }

    pub(crate) fn bind_bytes<const TEXT: bool>(
        &mut self,
        index: i32,
        value: &[u8],
    ) -> Result<(), crate::Error> {
        let (pointer, release) = if value.is_empty() {
            (c"".as_ptr().cast(), libsqlite3_sys::SQLITE_STATIC())
        } else {
            (value.as_ptr(), libsqlite3_sys::SQLITE_TRANSIENT())
        };
        // SAFETY: SQLite copies nonempty input before returning; the empty sentinel is static.
        unsafe { self.put::<TEXT>(index, pointer, value.len(), release) }
    }

    pub(crate) fn bind_static<const TEXT: bool>(
        &mut self,
        index: i32,
        value: Static<[u8]>,
    ) -> Result<(), crate::Error> {
        // SAFETY: the static input remains live until SQLite releases the binding.
        unsafe {
            self.put::<TEXT>(
                index,
                value.0.as_ptr(),
                value.0.len(),
                libsqlite3_sys::SQLITE_STATIC(),
            )
        }
    }

    unsafe fn put<const TEXT: bool>(
        &mut self,
        index: i32,
        bytes: *const u8,
        length: usize,
        release: libsqlite3_sys::sqlite3_destructor_type,
    ) -> Result<(), crate::Error> {
        self.consume(length)?;
        let code = unsafe {
            if TEXT {
                libsqlite3_sys::sqlite3_bind_text64(
                    self.statement.as_ptr(),
                    index,
                    bytes.cast(),
                    length as u64,
                    release,
                    libsqlite3_sys::SQLITE_UTF8 as u8,
                )
            } else {
                libsqlite3_sys::sqlite3_bind_blob64(
                    self.statement.as_ptr(),
                    index,
                    bytes.cast(),
                    length as u64,
                    release,
                )
            }
        };
        self.result(
            if TEXT {
                sys::Action::BindText
            } else {
                sys::Action::BindBlob
            },
            code,
        )
    }

    fn consume(&mut self, bytes: usize) -> Result<(), crate::Error> {
        let left = self.remaining;
        let Some(next) = left.checked_sub(bytes) else {
            return Err(crate::Error::ParameterBytes {
                required: bytes,
                available: left,
            });
        };
        self.remaining = next;
        Ok(())
    }

    fn result(&self, action: sys::Action, code: i32) -> Result<(), crate::Error> {
        if code == libsqlite3_sys::SQLITE_OK {
            return Ok(());
        }
        let db = unsafe { libsqlite3_sys::sqlite3_db_handle(self.statement.as_ptr()) };
        Err(sys::ffi::failure(db, action, code).error())
    }
}
