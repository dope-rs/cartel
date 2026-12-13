use crate::{
    api::{Static, work::Work},
    conn::app,
    open::journal,
    row, sys,
};
use std::{cell, marker::PhantomData, mem, ptr};
use sys::sql::PrepareError;

pub(crate) enum Stored {}

/// Owns one live native statement, tied to the database that prepared it.
pub(crate) struct Statement<Owner = Stored> {
    pub(in crate::engine) raw: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>,
    database: PhantomData<Owner>,
}

impl Statement {
    pub(in crate::engine) fn catalog(
        db: app::CatalogDb<'_>,
        work: &Work,
        sql: sys::Sql<'_>,
        flags: u32,
    ) -> Result<Self, PrepareError> {
        let stmt = Statement::prepare(db.connection(), work, sql, flags)?;
        Ok(Self {
            raw: stmt.raw,
            database: PhantomData,
        })
    }
}

impl<'db> Statement<&'db sys::Connection> {
    pub(super) fn prepare(
        db: &'db sys::Connection,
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
                db.raw.as_ptr(),
                bytes.as_ptr().cast(),
                bytes.len() as i32,
                flags,
                &mut stmt,
                &mut tail,
            )
        };
        super::result(sys::Action::Prepare, code).map_err(PrepareError::Native)?;
        let stmt = ptr::NonNull::new(stmt).map(|raw| Self {
            raw,
            database: PhantomData,
        });
        let start = bytes.as_ptr().addr();
        let Some(rest) = tail
            .addr()
            .checked_sub(start)
            .and_then(|offset| bytes.get(offset..))
        else {
            if let Some(stmt) = stmt {
                stmt.retire(work);
            }
            return Err(PrepareError::Window {
                delta: tail.addr().wrapping_sub(start),
                len: bytes.len(),
            });
        };
        let stmt = stmt.ok_or(PrepareError::Missing(bytes.len() as u32))?;
        let tail = rest.trim_ascii_start();
        if !matches!(tail, [] | [0]) {
            stmt.retire(work);
            return Err(PrepareError::Tail((bytes.len() - tail.len()) as u32));
        }
        Ok(stmt)
    }

    pub(in crate::engine) fn integer(&mut self) -> Result<i64, sys::Failure> {
        Ok(sys::Row::first(self, row::Class::Integer)?.integer(0))
    }

    pub(super) fn journal(&mut self) -> Result<journal::Mode, sys::Failure> {
        let bytes = sys::Row::first(self, row::Class::Text)?.bytes::<true>(0)?;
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
}

impl<Owner> Statement<Owner> {
    pub(crate) fn binder(&mut self, bytes: usize) -> Binder<'_> {
        Binder {
            statement: self.raw,
            remaining: bytes,
            loan: PhantomData,
        }
    }

    pub(crate) fn is_active(&self) -> bool {
        is_active(self.raw)
    }

    pub(crate) fn shape<const P: usize, const N: usize>(
        &self,
        params: [usize; P],
        columns: [usize; N],
    ) -> Result<(u32, u32), sys::Failure> {
        const { assert!(N <= P && P <= 1) };
        let Some(&expected) = params.first() else {
            return Ok((0, 0));
        };
        let actual =
            unsafe { libsqlite3_sys::sqlite3_bind_parameter_count(self.raw.as_ptr()) } as u32;
        if expected != usize::MAX && actual as usize != expected {
            return Err(crate::Error::ParameterCount {
                expected,
                actual: actual as usize,
            }
            .into());
        }
        let width = columns
            .first()
            .map_or(Ok(0), |&n| check_cols(self.columns(), n))?;
        Ok((actual, width))
    }

    pub(crate) fn columns(&self) -> u32 {
        unsafe { libsqlite3_sys::sqlite3_column_count(self.raw.as_ptr()) as u32 }
    }

    pub(crate) fn is_readonly(&self) -> bool {
        // SAFETY: this owner retains the live native statement.
        unsafe { libsqlite3_sys::sqlite3_stmt_readonly(self.raw.as_ptr()) != 0 }
    }

    /// Rows changed by the most recent completed statement on this statement's connection.
    pub(crate) fn changes(&self) -> u64 {
        // SAFETY: this live statement retains its open connection for `'db`.
        unsafe { libsqlite3_sys::sqlite3_changes64(handle(self.raw)).cast_unsigned() }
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

    pub(crate) fn step(&mut self) -> i32 {
        unsafe { libsqlite3_sys::sqlite3_step(self.raw.as_ptr()) }
    }

    pub(crate) fn reset(&mut self) -> i32 {
        unsafe { libsqlite3_sys::sqlite3_reset(self.raw.as_ptr()) }
    }

    pub(crate) fn clear(&mut self) {
        // SAFETY: the live, nonnull statement passes the native clear admission.
        unsafe { libsqlite3_sys::sqlite3_clear_bindings(self.raw.as_ptr()) };
    }

    pub(in crate::engine) fn finalize(self) -> Option<sys::Finalized> {
        let code = unsafe { libsqlite3_sys::sqlite3_finalize(self.raw.as_ptr()) };
        super::result(sys::Action::Finalize, code)
            .err()
            .map(sys::Finalized)
    }

    pub(crate) fn retire(self, work: &Work) {
        if let Some(fault) = self.finalize() {
            work.health.finalized(fault);
        }
    }
}

pub(super) fn check_cols(actual: u32, expected: usize) -> Result<u32, crate::Error> {
    if expected != usize::MAX && actual as usize != expected {
        return Err(crate::Error::ColumnCount {
            expected,
            actual: actual as usize,
        });
    }
    Ok(actual)
}

pub(crate) struct Ending(cell::Cell<Option<ptr::NonNull<libsqlite3_sys::sqlite3_stmt>>>);

impl Ending {
    pub(crate) const fn new() -> Self {
        Self(cell::Cell::new(None))
    }

    pub(in crate::engine) fn step(&self, stmt: &mut Statement) -> i32 {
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
            (unsafe { libsqlite3_sys::sqlite3_stmt_busy(stmt.as_ptr()) == 0 }) && !is_active(stmt)
        })
    }
}

fn is_active(stmt: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>) -> bool {
    super::is_active(handle(stmt))
}

fn handle(stmt: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>) -> *mut libsqlite3_sys::sqlite3 {
    unsafe { libsqlite3_sys::sqlite3_db_handle(stmt.as_ptr()) }
}

/// Readable bytes paired with the only native destructor their lifetime admits.
struct Input<'a>(&'a [u8], libsqlite3_sys::sqlite3_destructor_type);

impl<'a> Input<'a> {
    /// SQLite copies these bytes before the bind returns.
    fn copied(bytes: &'a [u8]) -> Self {
        Self(bytes, libsqlite3_sys::SQLITE_TRANSIENT())
    }

    /// SQLite may read process-lived bytes until it releases the binding.
    fn held(value: Static<[u8]>) -> Self {
        Self(value.0, libsqlite3_sys::SQLITE_STATIC())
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
        super::result(sys::Action::BindNull, code).map_err(sys::Fault::error)
    }

    pub(crate) fn bind_integer(&mut self, index: i32, value: i64) -> Result<(), crate::Error> {
        self.consume(mem::size_of::<i64>())?;
        let code =
            unsafe { libsqlite3_sys::sqlite3_bind_int64(self.statement.as_ptr(), index, value) };
        super::result(sys::Action::BindInteger, code).map_err(sys::Fault::error)
    }

    pub(crate) fn bind_real(&mut self, index: i32, value: f64) -> Result<(), crate::Error> {
        self.consume(mem::size_of::<f64>())?;
        let code =
            unsafe { libsqlite3_sys::sqlite3_bind_double(self.statement.as_ptr(), index, value) };
        super::result(sys::Action::BindReal, code).map_err(sys::Fault::error)
    }

    pub(crate) fn bind_bytes<const TEXT: bool>(
        &mut self,
        index: i32,
        value: &[u8],
    ) -> Result<(), crate::Error> {
        let input = if value.is_empty() {
            Input::held(Static(c"".to_bytes()))
        } else {
            Input::copied(value)
        };
        self.put::<TEXT>(index, input)
    }

    pub(crate) fn bind_static<const TEXT: bool>(
        &mut self,
        index: i32,
        value: Static<[u8]>,
    ) -> Result<(), crate::Error> {
        self.put::<TEXT>(index, Input::held(value))
    }

    fn put<const TEXT: bool>(&mut self, index: i32, input: Input<'_>) -> Result<(), crate::Error> {
        let Input(bytes, release) = input;
        let length = bytes.len();
        self.consume(length)?;
        // SAFETY: the loaned statement is live, and Input pairs these readable bytes with the destructor their lifetime admits.
        let code = unsafe {
            if TEXT {
                libsqlite3_sys::sqlite3_bind_text64(
                    self.statement.as_ptr(),
                    index,
                    bytes.as_ptr().cast(),
                    length as u64,
                    release,
                    libsqlite3_sys::SQLITE_UTF8 as u8,
                )
            } else {
                libsqlite3_sys::sqlite3_bind_blob64(
                    self.statement.as_ptr(),
                    index,
                    bytes.as_ptr().cast(),
                    length as u64,
                    release,
                )
            }
        };
        super::result(
            if TEXT {
                sys::Action::BindText
            } else {
                sys::Action::BindBlob
            },
            code,
        )
        .map_err(sys::Fault::error)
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
}
