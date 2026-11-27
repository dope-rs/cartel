use std::{marker::PhantomData, mem, path, ptr};

pub use action::Action;
pub use code::Code;
pub(crate) use fault::{Failure, Fault};
use o3::{alloc::VecExt as _, base::marker::ThreadBound};
pub(crate) use sql::{Commands, Sql};
pub(crate) use step::{Step, step_result};
pub(crate) use tx::Tx;

use crate::{api::work, open::journal, row, sys};

mod action;
mod code;
mod fault;
mod pragma;
mod sql;
mod step;
mod tx;

pub(crate) struct Connection {
    raw: ptr::NonNull<libsqlite3_sys::sqlite3>,
    _thread: ThreadBound,
}

pub(crate) struct Filename(pub(in crate::engine) std::ffi::CString);

/// Owns a checked native statement while its original connection remains borrowed.
pub(crate) struct Statement<'call> {
    raw: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>,
    _call: PhantomData<&'call Connection>,
}

/// The exact error returned while consuming one native statement.
#[must_use]
#[repr(transparent)]
pub(crate) struct Finalized(Fault);

impl Finalized {
    pub(crate) fn into_error(self) -> crate::Error {
        self.0.error()
    }
}
enum Policy {
    ForeignKeys,
    Defensive,
    TrustedSchema,
}
impl Connection {
    const SAFETY_FLAGS: i32 = libsqlite3_sys::SQLITE_OPEN_NOMUTEX
        | libsqlite3_sys::SQLITE_OPEN_PRIVATECACHE
        | libsqlite3_sys::SQLITE_OPEN_NOFOLLOW
        | libsqlite3_sys::SQLITE_OPEN_EXRESCODE;

    pub(crate) fn open(path: &std::ffi::CStr, flags: i32) -> Result<Self, crate::Error> {
        let mut raw = ptr::null_mut();
        let code = unsafe {
            libsqlite3_sys::sqlite3_open_v2(
                path.as_ptr(),
                &mut raw,
                flags | Self::SAFETY_FLAGS,
                ptr::null(),
            )
        };
        let Some(raw) = ptr::NonNull::new(raw) else {
            return Err(sys::Fault::new(sys::Action::Open, sys::Code::new(code)).error());
        };
        let db = Self {
            raw,
            _thread: ThreadBound::NEW,
        };
        db.result(sys::Action::Open, code).map_err(Fault::error)?;
        db.configure(Policy::ForeignKeys)?;
        db.configure(Policy::Defensive)?;
        db.configure(Policy::TrustedSchema)?;
        Ok(db)
    }

    pub(crate) fn as_ptr(&self) -> *mut libsqlite3_sys::sqlite3 {
        self.raw.as_ptr()
    }

    pub(crate) fn transaction(&self) -> sys::Tx {
        transaction(self.raw.as_ptr())
    }

    pub(crate) fn limit(&self, id: i32, value: i32) -> i32 {
        unsafe { libsqlite3_sys::sqlite3_limit(self.raw.as_ptr(), id, value) }
    }

    pub(crate) fn autocheckpoint(&self, pages: i32) {
        // SAFETY: the live connection admits this infallible setter; it does not run the hook.
        unsafe { libsqlite3_sys::sqlite3_wal_autocheckpoint(self.raw.as_ptr(), pages) };
    }

    pub(crate) fn result(&self, action: sys::Action, code: i32) -> Result<(), Fault> {
        if code == libsqlite3_sys::SQLITE_OK {
            Ok(())
        } else {
            Err(self.failure(action, code))
        }
    }

    pub(crate) fn failure(&self, action: sys::Action, code: i32) -> sys::Fault {
        failure(self.raw.as_ptr(), action, code)
    }

    pub(crate) fn lookaside(
        &self,
        memory: *mut u8,
        layout: crate::memory::Lookaside,
    ) -> Result<(), Failure> {
        let (width, slots) = layout.sqlite_parts();
        let memory = if slots == 0 { ptr::null_mut() } else { memory };
        let code = unsafe {
            libsqlite3_sys::sqlite3_db_config(
                self.raw.as_ptr(),
                libsqlite3_sys::SQLITE_DBCONFIG_LOOKASIDE,
                memory.cast::<std::ffi::c_void>(),
                width,
                slots,
            )
        };
        self.result(sys::Action::Lookaside, code)
            .map_err(Failure::Native)
    }

    fn configure(&self, policy: Policy) -> Result<(), crate::Error> {
        let (option, enabled, action) = match policy {
            Policy::ForeignKeys => (
                libsqlite3_sys::SQLITE_DBCONFIG_ENABLE_FKEY,
                1,
                sys::Action::ForeignKeys,
            ),
            Policy::Defensive => (
                libsqlite3_sys::SQLITE_DBCONFIG_DEFENSIVE,
                1,
                sys::Action::Defensive,
            ),
            Policy::TrustedSchema => (
                libsqlite3_sys::SQLITE_DBCONFIG_TRUSTED_SCHEMA,
                0,
                sys::Action::TrustedSchema,
            ),
        };
        // These native flag cases apply enabled exactly; no readback is needed.
        let code = unsafe {
            libsqlite3_sys::sqlite3_db_config(
                self.raw.as_ptr(),
                option,
                enabled,
                ptr::null_mut::<std::ffi::c_int>(),
            )
        };
        self.result(action, code).map_err(Fault::error)
    }
}

/// # Safety
/// The statement and its original connection must both remain live for this call.
pub(crate) unsafe fn statement_result(
    stmt: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>,
    action: Action,
    code: i32,
) -> Result<(), crate::Error> {
    if code == libsqlite3_sys::SQLITE_OK {
        return Ok(());
    }
    let db = unsafe { libsqlite3_sys::sqlite3_db_handle(stmt.as_ptr()) };
    Err(failure(db, action, code).error())
}

/// # Safety
/// The statement and its original connection must both remain live for this call.
pub(crate) unsafe fn statement_tx(stmt: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>) -> Tx {
    let db = unsafe { libsqlite3_sys::sqlite3_db_handle(stmt.as_ptr()) };
    transaction(db)
}

fn transaction(db: *mut libsqlite3_sys::sqlite3) -> Tx {
    match unsafe { libsqlite3_sys::sqlite3_get_autocommit(db) } {
        0 => Tx::Active,
        _ => Tx::Idle,
    }
}

fn failure(db: *mut libsqlite3_sys::sqlite3, action: Action, code: i32) -> Fault {
    let extended = unsafe { libsqlite3_sys::sqlite3_extended_errcode(db) };
    let code = if extended == libsqlite3_sys::SQLITE_OK {
        code
    } else {
        extended
    };
    Fault::new(action, Code::new(code))
}

impl Filename {
    pub(crate) fn new(path: &path::Path, capacity: usize) -> Result<Self, crate::Error> {
        let bytes = path.as_os_str().as_encoded_bytes();
        if bytes.len() > capacity {
            return Err(crate::Error::PathBytes {
                actual: bytes.len(),
                capacity,
            });
        }
        if let Some(position) = bytes.iter().position(|byte| *byte == 0) {
            return Err(crate::Error::PathNul(position));
        }
        let total = bytes.len() + 1;
        let mut owned = Vec::new();
        owned.try_grow(total).map_err(crate::Error::Allocation)?;
        owned.extend_from_slice(bytes);
        owned.push(0);
        let path = unsafe { std::ffi::CString::from_vec_with_nul_unchecked(owned) };
        Ok(Self(path))
    }
}

/// # Safety
/// The statement and its original connection must remain live for this call.
pub(crate) unsafe fn statement_parameters(
    stmt: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>,
    expected: usize,
) -> Result<u32, crate::Error> {
    // SAFETY: the retained native statement owns its nonnegative signed nVar.
    let actual = unsafe { libsqlite3_sys::sqlite3_bind_parameter_count(stmt.as_ptr()) } as u32;
    if expected != usize::MAX && actual as usize != expected {
        return Err(crate::Error::ParameterCount {
            expected,
            actual: actual as usize,
        });
    }
    Ok(actual)
}

/// # Safety
/// The statement and its original connection must remain live for this call.
pub(crate) unsafe fn statement_columns(stmt: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>) -> u32 {
    // SAFETY: the live native statement returns its current u16 nResColumn.
    unsafe { libsqlite3_sys::sqlite3_column_count(stmt.as_ptr()) as u32 }
}

impl Connection {
    pub(crate) fn exec(&self, work: &work::Work, sql: &str) -> Result<(), Failure> {
        let sql = Sql::new(sql).map_err(|error| failed(work, error.into(), None))?;
        self.drain(work, sql)
    }

    pub(crate) fn execute(&self, work: &work::Work, sql: Sql<'_>) -> Result<(), Failure> {
        let stmt = sql
            .prepare(self, work, 0)
            .map_err(|error| failed(work, error.into(), None))?;
        end::<false>(work, stmt)
    }

    pub(crate) fn pragma(&self, work: &work::Work, name: &str, value: i64) -> Result<(), Failure> {
        let mut buffer = [mem::MaybeUninit::uninit(); _];
        let sql = pragma::sql(&mut buffer, name, value)
            .map_err(|error| failed(work, error.into(), None))?;
        self.drain(work, sql)
    }

    fn drain(&self, work: &work::Work, sql: Sql<'_>) -> Result<(), Failure> {
        let mut stmt = sql
            .prepare(self, work, 0)
            .map_err(|error| failed(work, error.into(), None))?;
        loop {
            match stmt.step() {
                Ok(Step::Row) => {}
                Ok(Step::Done) => return finish(work, stmt),
                Err(fault) => return Err(reject(work, stmt, fault.into())),
            }
        }
    }

    pub(crate) fn query_i64(&self, work: &work::Work, sql: &str) -> Result<i64, Failure> {
        let sql = Sql::new(sql).map_err(|error| failed(work, error.into(), None))?;
        let mut stmt = sql
            .prepare(self, work, 0)
            .map_err(|error| failed(work, error.into(), None))?;
        let value = match stmt.integer() {
            Ok(value) => value,
            Err(error) => return Err(reject(work, stmt, error)),
        };
        end::<true>(work, stmt)?;
        Ok(value)
    }

    pub(crate) fn journal(&self, work: &work::Work, sql: &str) -> Result<journal::Mode, Failure> {
        let sql = Sql::new(sql).map_err(|error| failed(work, error.into(), None))?;
        let mut stmt = sql
            .prepare(self, work, 0)
            .map_err(|error| failed(work, error.into(), None))?;
        let value = match stmt.journal() {
            Ok(value) => value,
            Err(error) => return Err(reject(work, stmt, error)),
        };
        end::<true>(work, stmt)?;
        Ok(value)
    }
}

fn failed(work: &work::Work, error: Failure, cleanup: Option<Finalized>) -> Failure {
    let work = work.charge();
    if let Some(finalized) = cleanup
        && !finalized.0.is_repeated(&error)
    {
        work.finalized(finalized);
    }
    error.charged(work.charge())
}

fn reject(work: &work::Work, stmt: Statement<'_>, error: Failure) -> Failure {
    failed(work, error, finalize(stmt.raw))
}

fn finish(work: &work::Work, stmt: Statement<'_>) -> Result<(), Failure> {
    match finalize(stmt.raw) {
        None => {
            work.charge();
            work.charge().output(())
        }
        Some(finalized) => Err(failed(work, Failure::Native(finalized.0), None)),
    }
}

fn end<const ROW: bool>(work: &work::Work, mut stmt: Statement<'_>) -> Result<(), Failure> {
    if !ROW {
        // SAFETY: this statement keeps its original native connection live.
        if let Err(error) = unsafe { statement_parameters(stmt.raw, 0) } {
            return Err(reject(work, stmt, error.into()));
        }
        if let Err(error) = stmt.columns(0) {
            return Err(reject(work, stmt, error.into()));
        }
    }
    match stmt.step() {
        Ok(Step::Done) => finish(work, stmt),
        Ok(Step::Row) => {
            let expected = usize::from(ROW);
            let error = crate::Error::UnexpectedRows {
                expected,
                minimum: expected + 1,
            };
            Err(reject(work, stmt, error.into()))
        }
        Err(fault) => Err(reject(work, stmt, fault.into())),
    }
}

impl Statement<'_> {
    pub(crate) fn into_raw(self) -> ptr::NonNull<libsqlite3_sys::sqlite3_stmt> {
        self.raw
    }

    fn step(&mut self) -> Result<sys::Step, Fault> {
        let code = unsafe { libsqlite3_sys::sqlite3_step(self.raw.as_ptr()) };
        match step_result(code) {
            Ok(step) => Ok(step),
            Err(code) => Err(Fault::new(Action::Step, code)),
        }
    }

    fn first(&mut self) -> Result<(), Failure> {
        self.columns(1)?;
        match self.step()? {
            Step::Row => Ok(()),
            Step::Done => Err(crate::Error::QueryReturnedNoRows.into()),
        }
    }

    fn journal(&mut self) -> Result<journal::Mode, Failure> {
        self.first()?;
        self.kind(0, row::Class::Text)?;
        let bytes = self.text(0)?;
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

    fn columns(&self, expected: usize) -> Result<(), crate::Error> {
        // SAFETY: this owner retains its live statement and original connection.
        let actual = unsafe { statement_columns(self.raw) } as usize;
        if actual != expected {
            return Err(crate::Error::ColumnCount { expected, actual });
        }
        Ok(())
    }

    fn integer(&mut self) -> Result<i64, Failure> {
        self.first()?;
        self.kind(0, row::Class::Integer)?;
        Ok(unsafe { libsqlite3_sys::sqlite3_column_int64(self.raw.as_ptr(), 0) })
    }

    fn kind(&self, column: i32, expected: row::Class) -> Result<(), crate::Error> {
        let actual = unsafe { row::raw::kind(self.raw, column) };
        if !expected.is_match(actual) {
            return Err(crate::Error::ColumnType {
                column,
                expected,
                actual,
            });
        }
        Ok(())
    }

    fn text(&self, column: i32) -> Result<&[u8], crate::Error> {
        // SAFETY: the current row and checked column remain live while self is
        // borrowed; this internal caller reads no other representation of the column.
        unsafe { row::raw::text(self.raw, column) }
    }
}

pub(crate) fn finalize(stmt: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>) -> Option<Finalized> {
    let code = unsafe { libsqlite3_sys::sqlite3_finalize(stmt.as_ptr()) };
    if code == libsqlite3_sys::SQLITE_OK {
        None
    } else {
        Some(Finalized(Fault::new(Action::Finalize, Code::new(code))))
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // SAFETY: self owns the live connection, with every statement retired
        // inside its allocator scope and no escaping backup or blob handle.
        // Native close can only reject an invalid handle or unretired objects.
        unsafe { libsqlite3_sys::sqlite3_close(self.raw.as_ptr()) };
    }
}

const _: () = {
    assert!(mem::size_of::<usize>() <= mem::size_of::<u64>());
    assert!(mem::size_of::<Finalized>() == mem::size_of::<Fault>());
    assert!(mem::size_of::<Option<Finalized>>() == mem::size_of::<Option<Fault>>());
};
