use crate::{api, config, limits, runtime::heap, sys};
use api::work;
use cleanup::Pending;
pub(crate) use depth::{Count, Depth, Permit};
use guard::Guard;
use health::Health;
use std::{mem, ptr, result};
use work::meter::{Meter, Tick};

pub(crate) mod cleanup;
mod depth;
pub(crate) mod guard;
mod health;
mod meter;
pub(crate) mod raw;

pub(crate) struct Work {
    pub(crate) heap: heap::raw::Retained,
    pub(in crate::engine::api) meter: Meter,
    health: Health,
    pub(crate) pending: Pending,
    pub(crate) depth: Depth,
}

/// The consumed cleanup owner has terminalized its source before issuing this receipt.
pub(in crate::engine::api::work) struct Failed<'work>(&'work Work);

impl Work {
    pub(crate) const fn new(heap: heap::raw::Retained) -> Self {
        Self {
            heap,
            meter: Meter::new(),
            health: Health::new(),
            pending: Pending::new(),
            depth: Depth::new(),
        }
    }

    pub(crate) fn reset(&self) {
        self.meter.reset();
    }

    fn fail_cleanup(&self) -> Failed<'_> {
        self.pending.fail();
        self.depth.reset();
        self.health.fail();
        self.meter.reset();
        Failed(self)
    }

    pub(crate) fn finalized(&self, error: sys::Finalized) {
        self.health.finalized(error);
    }

    pub(crate) fn revert(&self, depth: Count) {
        self.pending.savepoint(depth);
    }

    pub(crate) fn native<T>(&self, result: Result<T, sys::Fault>) -> Result<T, crate::Error> {
        match result {
            Ok(_) if !self.available() => Err(crate::Error::WorkExhausted),
            Ok(value) => Ok(value),
            Err(fault) => Err(fault.charged(self).error()),
        }
    }

    pub(crate) fn output<T>(&self, value: T) -> Result<T, sys::Failure> {
        if self.available() {
            Ok(value)
        } else {
            Err(crate::Error::WorkExhausted.into())
        }
    }

    pub(crate) fn begin<R>(
        &self,
        primary: limits::Progress,
    ) -> result::Result<Guard<'_, R>, crate::Error> {
        self.health.check()?;
        self.meter.begin_call(primary)?;
        Ok(Guard::new(self))
    }

    /// The owning native lease delivers retained errors only after all work has stopped.
    pub(crate) fn take_errors(&self) -> Option<(crate::Error, Option<crate::Error>)> {
        self.health.take()
    }

    pub(crate) fn progress(&self, db: &sys::Connection, interval: i32) {
        unsafe {
            libsqlite3_sys::sqlite3_progress_handler(
                db.as_ptr(),
                interval,
                Some(progress),
                ptr::from_ref(self).cast_mut().cast(),
            );
        }
    }

    /// The admitted connection remains open until its exclusive owner drops.
    /// The native setter only rejects an invalid handle; registration and
    /// advisory statement expiration cannot allocate or invoke callbacks.
    pub(crate) fn authorizer<const SCHEMA: bool>(&self, db: &sys::Connection) {
        unsafe {
            libsqlite3_sys::sqlite3_set_authorizer(
                db.as_ptr(),
                Some(authorize::<SCHEMA>),
                ptr::from_ref(self).cast_mut().cast(),
            );
        }
    }

    /// Refreshes callbacks before a forgotten borrow is reclaimed by its pinned owner.
    pub(crate) fn refresh(&self, db: &sys::Connection) {
        self.progress(db, config::Budget::PROGRESS_INTERVAL);
        self.authorizer::<false>(db);
    }
}

impl Failed<'_> {
    fn retain(self, error: crate::Error) {
        self.0.health.cleanup(error);
    }
}

const _: () = assert!(mem::size_of::<Work>() <= 12 * mem::size_of::<usize>());

unsafe extern "C" fn progress(context: *mut std::ffi::c_void) -> std::ffi::c_int {
    let work = unsafe { &*context.cast::<work::Work>() };
    match work.meter.tick() {
        Tick::Continue => 0,
        Tick::Stop => 1,
    }
}

unsafe extern "C" fn authorize<const SCHEMA: bool>(
    context: *mut std::ffi::c_void,
    action: std::ffi::c_int,
    first: *const std::ffi::c_char,
    second: *const std::ffi::c_char,
    _: *const std::ffi::c_char,
    _: *const std::ffi::c_char,
) -> std::ffi::c_int {
    let work = unsafe { &*context.cast::<work::Work>() };
    let denied = match action {
        libsqlite3_sys::SQLITE_PRAGMA if SCHEMA && !first.is_null() => {
            // SQLite supplies the pragma name as a NUL-terminated string for this call.
            let name = unsafe { std::ffi::CStr::from_ptr(first) }.to_bytes();
            !name.eq_ignore_ascii_case(b"user_version") && !name.eq_ignore_ascii_case(b"table_info")
        }
        libsqlite3_sys::SQLITE_PRAGMA
        | libsqlite3_sys::SQLITE_ATTACH
        | libsqlite3_sys::SQLITE_DETACH
        | libsqlite3_sys::SQLITE_CREATE_VTABLE
        | libsqlite3_sys::SQLITE_DROP_VTABLE => true,
        libsqlite3_sys::SQLITE_FUNCTION => {
            second.is_null()
                || unsafe { std::ffi::CStr::from_ptr(second) }
                    .to_bytes()
                    .eq_ignore_ascii_case(b"load_extension")
        }
        libsqlite3_sys::SQLITE_TRANSACTION | libsqlite3_sys::SQLITE_SAVEPOINT => {
            work.meter.denied()
        }
        action => !(libsqlite3_sys::SQLITE_CREATE_INDEX..=libsqlite3_sys::SQLITE_RECURSIVE)
            .contains(&action),
    };
    if denied {
        libsqlite3_sys::SQLITE_DENY
    } else {
        libsqlite3_sys::SQLITE_OK
    }
}
