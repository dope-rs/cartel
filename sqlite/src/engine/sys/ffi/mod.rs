use crate::{api::work, open::journal, sys};
use o3::{alloc::VecExt as _, base::marker::ThreadBound};
use std::{mem, path, ptr};
use sys::{Action, Failure, Fault, Sql, Step};

mod stmts;
pub(crate) use stmts::{Binder, Statement};

pub(crate) struct Connection {
    raw: ptr::NonNull<libsqlite3_sys::sqlite3>,
    _thread: ThreadBound,
}

pub(crate) struct Filename(pub(in crate::engine) std::ffi::CString);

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

    pub(crate) fn limit(&self, id: i32, value: i32) -> i32 {
        unsafe { libsqlite3_sys::sqlite3_limit(self.raw.as_ptr(), id, value) }
    }

    pub(crate) fn checkpoint(&self, pages: u32) -> Result<(), crate::Error> {
        let Ok(limit) = i32::try_from(pages) else {
            return Err(crate::Error::CheckpointPages { value: pages });
        };
        // SAFETY: SQLite only installs or clears its hook on this live connection.
        unsafe { libsqlite3_sys::sqlite3_wal_autocheckpoint(self.raw.as_ptr(), limit) };
        Ok(())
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
        // SAFETY: these flag opcodes accept an int value and a null int pointer for readback.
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

impl Connection {
    fn transient<'db>(
        &'db self,
        work: &work::Work,
        sql: Sql<'_>,
    ) -> Result<Statement<'db>, Failure> {
        Statement::prepare(self, work, sql, 0)
            .map_err(|error| sys::failed(work, error.into(), None))
    }

    pub(crate) fn exec(&self, work: &work::Work, sql: &str) -> Result<(), Failure> {
        let sql = Sql::new(sql).map_err(|error| sys::failed(work, error.into(), None))?;
        self.drain(work, sql)
    }

    pub(crate) fn execute(&self, work: &work::Work, sql: Sql<'_>) -> Result<(), Failure> {
        let stmt = self.transient(work, sql)?;
        sys::end::<false>(work, stmt)
    }

    pub(crate) fn pragma(&self, work: &work::Work, name: &str, value: i64) -> Result<(), Failure> {
        let mut buffer = [mem::MaybeUninit::uninit(); _];
        let sql = Sql::pragma(&mut buffer, name, value)
            .map_err(|error| sys::failed(work, error.into(), None))?;
        self.drain(work, sql)
    }

    fn drain(&self, work: &work::Work, sql: Sql<'_>) -> Result<(), Failure> {
        let mut stmt = self.transient(work, sql)?;
        loop {
            match stmt.step() {
                Ok(Step::Row) => {}
                Ok(Step::Done) => return sys::finish(work, stmt),
                Err(code) => {
                    return Err(sys::reject(
                        work,
                        stmt,
                        Fault::new(Action::Step, code).into(),
                    ));
                }
            }
        }
    }

    pub(crate) fn query_i64(&self, work: &work::Work, sql: &str) -> Result<i64, Failure> {
        let sql = Sql::new(sql).map_err(|error| sys::failed(work, error.into(), None))?;
        let mut stmt = self.transient(work, sql)?;
        let value = match stmt.integer() {
            Ok(value) => value,
            Err(error) => return Err(sys::reject(work, stmt, error)),
        };
        sys::end::<true>(work, stmt)?;
        Ok(value)
    }

    pub(crate) fn journal(&self, work: &work::Work, sql: &str) -> Result<journal::Mode, Failure> {
        let sql = Sql::new(sql).map_err(|error| sys::failed(work, error.into(), None))?;
        let mut stmt = self.transient(work, sql)?;
        let value = match stmt.journal() {
            Ok(value) => value,
            Err(error) => return Err(sys::reject(work, stmt, error)),
        };
        sys::end::<true>(work, stmt)?;
        Ok(value)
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

fn failure(db: *mut libsqlite3_sys::sqlite3, action: sys::Action, code: i32) -> sys::Fault {
    let extended = unsafe { libsqlite3_sys::sqlite3_extended_errcode(db) };
    let code = if extended == libsqlite3_sys::SQLITE_OK {
        code
    } else {
        extended
    };
    sys::Fault::new(action, sys::Code::new(code))
}
