use crate::{api::work, open::journal, sys};
use o3::{alloc::VecExt as _, base::marker::ThreadBound};
use std::{marker::PhantomData, mem, path, ptr};
use sys::sql::PrepareError;
use sys::{Failure, Fault, Sql, Step};

mod stmts;
pub use stmts::Binder;
pub(crate) use stmts::{Ending, Statement};

pub(crate) struct Connection {
    raw: ptr::NonNull<libsqlite3_sys::sqlite3>,
    _thread: ThreadBound,
}

pub(crate) struct Filename(pub(in crate::engine) std::ffi::CString);

#[repr(i32)]
enum Policy {
    ForeignKeys = libsqlite3_sys::SQLITE_DBCONFIG_ENABLE_FKEY,
    Defensive = libsqlite3_sys::SQLITE_DBCONFIG_DEFENSIVE,
    TrustedSchema = libsqlite3_sys::SQLITE_DBCONFIG_TRUSTED_SCHEMA,
}
impl Connection {
    pub(in crate::engine) fn prepare<'db, 'sql>(
        &'db self,
        sql: sys::Sql<'sql>,
        flags: u32,
    ) -> Result<(Option<Statement<'db>>, sys::Sql<'sql>), PrepareError> {
        let bytes = sql.bytes();
        let mut stmt = ptr::null_mut();
        let mut tail = ptr::null();
        // SAFETY: Sql admits this length for the live input and both outputs are writable.
        let code = unsafe {
            libsqlite3_sys::sqlite3_prepare_v3(
                self.as_ptr(),
                bytes.as_ptr().cast(),
                bytes.len() as i32,
                flags,
                &mut stmt,
                &mut tail,
            )
        };
        result(sys::Action::Prepare, code).map_err(PrepareError::Native)?;
        let stmt = ptr::NonNull::new(stmt).map(|raw| Statement {
            raw,
            database: PhantomData,
        });
        let offset = tail.addr().wrapping_sub(bytes.as_ptr().addr());
        Ok((stmt, sql.suffix(offset)))
    }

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
        result(sys::Action::Open, code).map_err(Fault::error)?;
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
        result(sys::Action::Lookaside, code).map_err(Failure::Native)
    }

    fn configure(&self, policy: Policy) -> Result<(), crate::Error> {
        let (enabled, action) = match policy {
            Policy::ForeignKeys => (1, sys::Action::ForeignKeys),
            Policy::Defensive => (1, sys::Action::Defensive),
            Policy::TrustedSchema => (0, sys::Action::TrustedSchema),
        };
        // SAFETY: these flag opcodes accept an int value and a null int pointer for readback.
        let code = unsafe {
            libsqlite3_sys::sqlite3_db_config(
                self.raw.as_ptr(),
                policy as i32,
                enabled,
                ptr::null_mut::<std::ffi::c_int>(),
            )
        };
        result(action, code).map_err(Fault::error)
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
    pub(in crate::engine) fn transient<'db, const PREPAID: bool>(
        &'db self,
        work: &work::Work,
        sql: Sql<'_>,
    ) -> Result<Statement<'db>, Failure> {
        let stmt = Statement::prepare(self, work, sql, 0)
            .map_err(|error| Failure::from(error).charged(work.charge::<2>()))?;
        if PREPAID && let Err(error) = work.charge::<2>().output(()) {
            stmt.retire(work);
            return Err(error);
        }
        Ok(stmt)
    }

    pub(crate) fn execute(&self, work: &work::Work, sql: Sql<'_>) -> Result<(), Failure> {
        let stmt = self.transient::<false>(work, sql)?;
        let shape = stmt.shape([0], [0]).map(drop);
        sys::complete::<false, _>(work, stmt, shape)
    }

    pub(crate) fn pragma(
        &self,
        work: &work::Work,
        name: &std::ffi::CStr,
        value: i64,
    ) -> Result<(), Failure> {
        let mut buffer = [mem::MaybeUninit::uninit(); _];
        self.exec(work, Sql::pragma(work, &mut buffer, name, value)?)
    }

    pub(crate) fn exec(&self, work: &work::Work, sql: Sql<'_>) -> Result<(), Failure> {
        let mut stmt = self.transient::<false>(work, sql)?;
        let result = loop {
            match Step::try_from(stmt.step()) {
                Ok(Step::Row) => {}
                Ok(Step::Done) => break Ok(()),
                Err(fault) => break Err(fault.into()),
            }
        };
        sys::finish(work, stmt, result)
    }

    pub(in crate::engine) fn control(
        &self,
        work: &work::Work,
        op: sys::Control,
    ) -> Result<(), Failure> {
        let _grant = work.grant(work::Permission::Control);
        let mut buffer = [0; _];
        let mut stmt = self.transient::<true>(work, op.sql(&mut buffer))?;
        let result = Step::try_from(stmt.step()).map(drop).map_err(Into::into);
        Failure::settle(work, result, stmt.finalize())
    }

    pub(in crate::engine) fn is_active(&self) -> bool {
        is_active(self.as_ptr())
    }

    pub(crate) fn integer(&self, work: &work::Work, sql: Sql<'_>) -> Result<i64, Failure> {
        let mut stmt = self.transient::<false>(work, sql)?;
        let value = stmt.integer();
        sys::complete::<true, _>(work, stmt, value)
    }

    pub(crate) fn journal(
        &self,
        work: &work::Work,
        sql: Sql<'_>,
    ) -> Result<journal::Mode, Failure> {
        let mut stmt = self.transient::<false>(work, sql)?;
        let value = stmt.journal();
        sys::complete::<true, _>(work, stmt, value)
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // SAFETY: self owns the live connection, with every statement retired
        // and no escaping backup or blob handle.
        // Native close can only reject an invalid handle or unretired objects.
        unsafe { libsqlite3_sys::sqlite3_close(self.raw.as_ptr()) };
    }
}

fn is_active(db: *mut libsqlite3_sys::sqlite3) -> bool {
    unsafe { libsqlite3_sys::sqlite3_get_autocommit(db) == 0 }
}

fn result(action: sys::Action, code: i32) -> Result<(), Fault> {
    if code == libsqlite3_sys::SQLITE_OK {
        Ok(())
    } else {
        Err(Fault::new(action, sys::Code::new(code)))
    }
}
