use crate::{
    api::work,
    conn::app,
    open::journal,
    runtime::{self, Error, local},
    sys,
};
use o3::{
    alloc::array,
    base::{cell, marker::ThreadBound},
};
use std::{cell::Cell, marker::PhantomData, mem, ops, ptr};
use sys::{Failure, Fault, Sql, Step};

mod row;
mod stmts;
pub(crate) use row::Row;
pub use stmts::Binder;
pub(crate) use stmts::{Ending, Statement};

pub(crate) struct Connection {
    raw: ptr::NonNull<libsqlite3_sys::sqlite3>,
    _thread: ThreadBound,
}

#[derive(Default)]
pub(crate) struct Database(Cell<Option<ptr::NonNull<libsqlite3_sys::sqlite3>>>);

pub(crate) struct Lease<'s>(mem::ManuallyDrop<Connection>, PhantomData<&'s Database>);

impl ops::Deref for Lease<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self.0
    }
}

impl Database {
    pub(crate) fn initialize(_: runtime::raw::Permit) -> Result<(), Error> {
        if has_option(c"ENABLE_MEMORY_MANAGEMENT") {
            return Err(Error::GlobalCache);
        }
        if !has_option(c"DISABLE_PAGECACHE_OVERFLOW_STATS") {
            return Err(Error::CacheStats);
        }
        if has_option(c"ENABLE_STMTVTAB") {
            return Err(Error::StatementVtab);
        }
        if has_option(c"OMIT_WSD") {
            return Err(Error::WritableStatic);
        }
        if has_option(c"ENABLE_SQLLOG") {
            return Err(Error::StatementLog);
        }
        let code =
            unsafe { libsqlite3_sys::sqlite3_config(libsqlite3_sys::SQLITE_CONFIG_MULTITHREAD) };
        if code != libsqlite3_sys::SQLITE_OK {
            return Err(Error::Threading(sys::Code::new(code)));
        }
        let cache = libsqlite3_sys::sqlite3_pcache_methods2 {
            iVersion: 1,
            pArg: ptr::null_mut(),
            xInit: None,
            xShutdown: None,
            xCreate: None,
            xCachesize: None,
            xPagecount: None,
            xFetch: None,
            xUnpin: None,
            xRekey: None,
            xTruncate: None,
            xDestroy: None,
            xShrink: None,
        };
        // SAFETY: MULTITHREAD admitted the uninitialized phase, and Permit excludes
        // concurrent calls. These native cases only copy values, invoke no callbacks,
        // and return SQLITE_OK. Each connection installs lookaside before its first SQL.
        // A null xInit selects the audited native cache, replacing any prior custom cache.
        unsafe {
            libsqlite3_sys::sqlite3_config(libsqlite3_sys::SQLITE_CONFIG_URI, 0);
            libsqlite3_sys::sqlite3_config(libsqlite3_sys::SQLITE_CONFIG_MEMSTATUS, 0);
            libsqlite3_sys::sqlite3_config(libsqlite3_sys::SQLITE_CONFIG_LOOKASIDE, 0, 0);
            libsqlite3_sys::sqlite3_config(
                libsqlite3_sys::SQLITE_CONFIG_PAGECACHE,
                ptr::null_mut::<std::ffi::c_void>(),
                0,
                20,
            );
            libsqlite3_sys::sqlite3_config(libsqlite3_sys::SQLITE_CONFIG_PCACHE2, &raw const cache);
        }
        let code = unsafe { libsqlite3_sys::sqlite3_initialize() };
        if code != libsqlite3_sys::SQLITE_OK {
            // SAFETY: the permit retains exclusive startup authority and we rejected OMIT_WSD,
            // the only native build path where shutdown can return a non-OK code.
            unsafe { libsqlite3_sys::sqlite3_shutdown() };
            return Err(Error::Initialization(sys::Code::new(code)));
        }
        Ok(())
    }

    pub(in crate::engine) fn install(vacant: app::Vacant<'_>, db: Connection) {
        vacant.target().0.set(Some(mem::ManuallyDrop::new(db).raw));
    }

    pub(in crate::engine) fn get(&self) -> Option<Lease<'_>> {
        let db = Connection::new(self.0.get()?);
        Some(Lease(mem::ManuallyDrop::new(db), PhantomData))
    }

    pub(crate) fn take(close: app::Close<'_>) -> Option<Connection> {
        close.target().0.take().map(Connection::new)
    }
}

#[repr(i32)]
enum Policy {
    ForeignKeys = libsqlite3_sys::SQLITE_DBCONFIG_ENABLE_FKEY,
    Defensive = libsqlite3_sys::SQLITE_DBCONFIG_DEFENSIVE,
    TrustedSchema = libsqlite3_sys::SQLITE_DBCONFIG_TRUSTED_SCHEMA,
}
impl Connection {
    const SAFETY_FLAGS: i32 = libsqlite3_sys::SQLITE_OPEN_NOMUTEX
        | libsqlite3_sys::SQLITE_OPEN_PRIVATECACHE
        | libsqlite3_sys::SQLITE_OPEN_NOFOLLOW
        | libsqlite3_sys::SQLITE_OPEN_EXRESCODE;

    fn new(raw: ptr::NonNull<libsqlite3_sys::sqlite3>) -> Self {
        Self {
            raw,
            _thread: ThreadBound::NEW,
        }
    }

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
        let db = Self::new(raw);
        result(sys::Action::Open, code).map_err(Fault::error)?;
        db.configure(Policy::ForeignKeys)?;
        db.configure(Policy::Defensive)?;
        db.configure(Policy::TrustedSchema)?;
        Ok(db)
    }

    pub(crate) fn progress(&self, work: &work::Work) {
        unsafe {
            libsqlite3_sys::sqlite3_progress_handler(
                self.raw.as_ptr(),
                crate::config::Budget::PROGRESS_OPS,
                Some(cell::raw::Bound::<work::Work>::progress),
                cell::raw::Bound::new(work).context(),
            );
        }
    }

    pub(crate) fn authorizer(&self, work: &work::Work) {
        unsafe {
            libsqlite3_sys::sqlite3_set_authorizer(
                self.raw.as_ptr(),
                Some(cell::raw::Bound::<work::Work>::authorizer),
                cell::raw::Bound::new(work).context(),
            );
        }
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

    pub(crate) fn lookaside<I: crate::catalogs::Catalog>(
        &self,
        source: &array::raw::Partition<local::Fields<'_, I>, app::Retired>,
    ) -> Result<(), Failure> {
        let (width, slots) = source.lookaside.sqlite_parts();
        let memory = if slots == 0 {
            ptr::null_mut()
        } else {
            source.tail_ptr()
        };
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

fn has_option(option: &std::ffi::CStr) -> bool {
    // SAFETY: in any phase, SQLite only compares this live NUL-terminated name with its static option table.
    unsafe { libsqlite3_sys::sqlite3_compileoption_used(option.as_ptr()) != 0 }
}

impl Connection {
    pub(in crate::engine) fn transient<'db, const PREPAID: bool>(
        &'db self,
        work: &work::Work,
        sql: Sql<'_>,
    ) -> Result<Statement<&'db Connection>, Failure> {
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
        is_active(self.raw.as_ptr())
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
