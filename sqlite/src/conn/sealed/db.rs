use crate::conn::sealed::{calls, clock, pad, program};
use std::{cell, marker, ptr, rc};

/// an open connection, lent by its `Db` or by a statement: SQLite closes none that has one
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(super) struct Conn<'d>(
    ptr::NonNull<libsqlite3_sys::sqlite3>,
    marker::PhantomData<&'d Db>,
);

pub(crate) struct Db {
    raw: ptr::NonNull<libsqlite3_sys::sqlite3>,
    pub(crate) clock: rc::Rc<clock::Clock>,
    pub(crate) pad: rc::Rc<pad::Pad>,
}

impl<'d> From<&'d Db> for Conn<'d> {
    fn from(db: &'d Db) -> Self {
        Self(db.raw, marker::PhantomData)
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        let conn = Conn::from(&*self);
        // SAFETY: the one owner takes its clock back and closes once
        let code = unsafe {
            use crate::conn::sealed::calls::sqlite3_close;
            calls::sqlite3_progress_handler(conn, 0, None, ptr::null());
            sqlite3_close(conn)
        };
        if code != libsqlite3_sys::SQLITE_OK {
            use std::mem::forget;
            forget(self.pad.clone());
        }
    }
}

extern "C" fn progress(clock: &clock::Clock) -> i32 {
    clock.is_over().into()
}

impl Db {
    /// what SQLite takes for the whole process, and only before anybody has started it: whoever comes later changes nothing
    fn settle() {
        use std::fs::read_dir;
        let mut threads = read_dir("/proc/self/task").into_iter().flatten();
        let is_alone = threads.next().is_some() && threads.next().is_none();
        if is_alone {
            // SAFETY: a thread is started by a thread, and this one is alone and busy here: nobody else uses SQLite
            unsafe {
                use crate::conn::sealed::calls::sqlite3_config;
                use libsqlite3_sys::{SQLITE_CONFIG_MEMSTATUS, SQLITE_MISUSE};
                if sqlite3_config(SQLITE_CONFIG_MEMSTATUS, 0) != SQLITE_MISUSE {
                    use crate::defaults::PIECE;
                    use libsqlite3_sys::SQLITE_CONFIG_PAGECACHE;
                    sqlite3_config(SQLITE_CONFIG_PAGECACHE, ptr::null::<u8>(), 0, -PIECE);
                }
            }
        }
    }

    pub(crate) fn open(name: &std::ffi::CStr, access: crate::Access) -> Result<Self, crate::Error> {
        use crate::conn::sealed::calls::{sqlite3_db_readonly, sqlite3_threadsafe};
        use libsqlite3_sys::{
            SQLITE_DBCONFIG_DQS_DDL, SQLITE_DBCONFIG_DQS_DML, SQLITE_OPEN_CREATE,
            SQLITE_OPEN_EXRESCODE, SQLITE_OPEN_NOMUTEX, SQLITE_OPEN_PRIVATECACHE,
            SQLITE_OPEN_READONLY, SQLITE_OPEN_READWRITE,
        };
        if sqlite3_threadsafe() == 0 {
            return Err(crate::Error::Build);
        }
        Self::settle();
        let flags = SQLITE_OPEN_PRIVATECACHE
            | SQLITE_OPEN_NOMUTEX
            | SQLITE_OPEN_EXRESCODE
            | match access {
                crate::Access::Create => SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE,
                crate::Access::ReadWrite => SQLITE_OPEN_READWRITE,
                crate::Access::ReadOnly => SQLITE_OPEN_READONLY,
            };
        let mut raw = None;
        // SAFETY: this SQLite is made for threads, and the flags are one of the three sets that it takes
        let code = unsafe {
            use crate::conn::sealed::calls::sqlite3_open_v2;
            sqlite3_open_v2(name.into(), &mut raw, flags, None)
        };
        let Some(raw) = raw else {
            return Err(Self::said(crate::Action::Open, code, "out of memory"));
        };
        let db = Self {
            raw,
            clock: rc::Rc::new(clock::Clock::new()),
            pad: rc::Rc::default(),
        };
        if code != libsqlite3_sys::SQLITE_OK {
            return Err(Self::fault((&db).into(), crate::Action::Open, code));
        }
        for quotes in [SQLITE_DBCONFIG_DQS_DML, SQLITE_DBCONFIG_DQS_DDL] {
            let mut is_on = -1;
            // SAFETY: both of these switches take a number and the place of the answer
            unsafe {
                use crate::conn::sealed::calls::sqlite3_db_config;
                sqlite3_db_config((&db).into(), quotes, 0, &mut is_on);
            }
            if is_on != 0 {
                return Err(crate::Error::Setting("SQLITE_DQS"));
            }
        }
        if !matches!(access, crate::Access::ReadOnly)
            && sqlite3_db_readonly((&db).into(), c"main".into()) != 0
        {
            return Err(crate::Error::Readonly);
        }
        let data = rc::Rc::as_ptr(&db.clock).cast();
        // SAFETY: `progress` gets this clock, which stands until `Drop` takes it back
        unsafe {
            use crate::defaults::STEPS;
            calls::sqlite3_progress_handler((&db).into(), STEPS, Some(progress), data);
        }
        Ok(db)
    }

    #[cold]
    fn said(action: crate::Action, code: i32, message: &str) -> crate::Error {
        use crate::Report;
        crate::Error::Database(Box::new(Report {
            code,
            action,
            message: message.into(),
        }))
    }

    #[cold]
    pub(super) fn fault(conn: Conn<'_>, action: crate::Action, code: i32) -> crate::Error {
        use crate::conn::sealed::calls::sqlite3_errmsg;
        use libsqlite3_sys::{SQLITE_BUSY, SQLITE_INTERRUPT};
        if code & 255 == SQLITE_BUSY {
            return crate::Error::Busy;
        }
        if code == SQLITE_INTERRUPT {
            return crate::Error::Held;
        }
        let Some(text) = sqlite3_errmsg(conn) else {
            return Self::said(action, code, "SQLite gives no message");
        };
        // SAFETY: a text of SQLite ends with a zero and stands until the next call, this copy comes first
        let text = unsafe { std::ffi::CStr::from_ptr(text.as_ptr()) };
        Self::said(action, code, &text.to_string_lossy())
    }

    pub(crate) fn prepare(&self, sql: &str) -> Result<program::Program, crate::Error> {
        let two = || {
            use libsqlite3_sys::SQLITE_ERROR;
            let action = crate::Action::Prepare;
            Self::said(action, SQLITE_ERROR, "a text holds one statement")
        };
        let len = i32::try_from(sql.len()).map_err(|_size| two())?;
        let (mut program, mut tail) = (None, ptr::null());
        // SAFETY: the text has the `len` bytes that SQLite reads
        let code = unsafe {
            use crate::conn::sealed::calls::sqlite3_prepare_v2;
            sqlite3_prepare_v2(self.into(), sql.as_ptr(), len, &mut program, &mut tail)
        };
        if code != libsqlite3_sys::SQLITE_OK {
            return Err(Self::fault(self.into(), crate::Action::Prepare, code));
        }
        let program = program.ok_or_else(two)?;
        if tail != sql.as_bytes().as_ptr_range().end {
            return Err(two());
        }
        Ok(program)
    }

    pub(crate) fn exec(&self, sql: &str) -> Result<(), crate::Error> {
        let mut next = self.prepare(sql)?.next()?;
        while let Some(stand) = next {
            next = stand.leave().next()?;
        }
        Ok(())
    }

    pub(crate) fn integer(&self, key: &'static str, sql: &str) -> Result<i64, crate::Error> {
        let room = cell::Cell::new(0);
        if let Some(mut stand) = self.prepare(sql)?.next()?
            && let Ok(n) = stand.line(&room).pop().integer()
            && stand.leave().next()?.is_none()
        {
            return Ok(n);
        }
        Err(crate::Error::Setting(key))
    }

    pub(crate) fn keys(&self, on: bool) -> Result<(), crate::Error> {
        self.exec(if on {
            "PRAGMA foreign_keys=ON"
        } else {
            "PRAGMA foreign_keys=OFF"
        })?;
        if self.integer("foreign_keys", "PRAGMA foreign_keys")? == i64::from(on) {
            Ok(())
        } else {
            Err(crate::Error::Setting("foreign_keys"))
        }
    }

    pub(crate) fn journal(&self, sql: &str, want: &str) -> Result<(), crate::Error> {
        let room = cell::Cell::new(32);
        if let Some(mut stand) = self.prepare(sql)?.next()?
            && let Ok(text) = stand.line(&room).pop().text()
            && text == want
            && stand.leave().next()?.is_none()
        {
            return Ok(());
        }
        Err(crate::Error::Setting("journal_mode"))
    }

    pub(crate) fn texts(&self, sql: &str) -> Result<Vec<String>, crate::Error> {
        let mut next = self.prepare(sql)?.next()?;
        let mut texts = Vec::new();
        while let Some(mut stand) = next {
            let room = cell::Cell::new(u32::MAX);
            texts.push(stand.line(&room).pop().text()?.to_owned());
            next = stand.leave().next()?;
        }
        Ok(texts)
    }

    pub(crate) fn changes(&self) -> i64 {
        use crate::conn::sealed::calls::sqlite3_changes64;
        sqlite3_changes64(self.into())
    }

    pub(crate) fn total(&self) -> i64 {
        use crate::conn::sealed::calls::sqlite3_total_changes64;
        sqlite3_total_changes64(self.into())
    }

    pub(crate) fn is_idle(&self) -> bool {
        use crate::conn::sealed::calls::sqlite3_txn_state;
        use libsqlite3_sys::SQLITE_TXN_NONE;
        sqlite3_txn_state(self.into(), None) == SQLITE_TXN_NONE
    }

    pub(crate) fn is_auto(&self) -> bool {
        use crate::conn::sealed::calls::sqlite3_get_autocommit;
        sqlite3_get_autocommit(self.into()) != 0
    }
}
