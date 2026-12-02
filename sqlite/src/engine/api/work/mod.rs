use crate::{api, config, limits, runtime::heap, sys};
use api::work;
use health::Health;
use std::{cell, mem, ptr};
use work::meter::{Meter, Tick};

mod health;
mod meter;

pub(crate) struct Work {
    pub(crate) heap: heap::raw::Retained,
    pub(in crate::engine) meter: Meter,
    pub(crate) health: Health,
    debt: cell::Cell<Debt>,
}

#[derive(Clone, Copy)]
enum Debt {
    None,
    Rollback,
    Failed,
}

impl Work {
    pub(crate) const fn new(heap: heap::raw::Retained) -> Self {
        Self {
            heap,
            meter: Meter::new(),
            health: Health::new(),
            debt: cell::Cell::new(Debt::None),
        }
    }

    pub(crate) fn reset(&self) {
        self.meter.reset();
    }

    pub(crate) fn rollback(&self) {
        if !matches!(self.debt.get(), Debt::Failed) {
            self.debt.set(Debt::Rollback);
        }
    }

    pub(crate) fn pending(&self) -> bool {
        matches!(self.debt.get(), Debt::Rollback)
    }

    pub(crate) fn cleanup(
        &self,
        controls: &mut api::stmt::Controls<'_>,
        progress: limits::Progress,
    ) -> Result<(), crate::Error> {
        if !self.pending() {
            return Ok(());
        }
        let result = match self.meter.cleanup(progress) {
            Ok(()) => self.native(api::stmt::control::execute::<2>(controls, self)),
            Err(error) => Err(error),
        };
        match result {
            Ok(()) => {
                self.debt.set(Debt::None);
                self.meter.finish();
                Ok(())
            }
            Err(error) => {
                self.debt.set(Debt::Failed);
                self.health.fail();
                self.meter.reset();
                Err(error)
            }
        }
    }

    pub(crate) fn finalized(&self, error: sys::Finalized) {
        self.health.finalized(error);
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

    pub(crate) fn charge(&self) -> &Self {
        self.meter.tick();
        self
    }

    pub(crate) fn admit(&self, primary: limits::Progress) -> Result<(), crate::Error> {
        self.health.check()?;
        self.meter.begin_call(primary)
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
    pub(crate) fn authorizer(&self, db: &sys::Connection) {
        unsafe {
            libsqlite3_sys::sqlite3_set_authorizer(
                db.as_ptr(),
                Some(authorize),
                ptr::from_ref(self).cast_mut().cast(),
            );
        }
    }

    /// Refreshes callbacks before a forgotten borrow is reclaimed by its pinned owner.
    pub(crate) fn refresh(&self, db: &sys::Connection) {
        self.progress(db, config::Budget::PROGRESS_INTERVAL);
        self.authorizer(db);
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

unsafe extern "C" fn authorize(
    context: *mut std::ffi::c_void,
    action: std::ffi::c_int,
    _: *const std::ffi::c_char,
    second: *const std::ffi::c_char,
    _: *const std::ffi::c_char,
    _: *const std::ffi::c_char,
) -> std::ffi::c_int {
    let work = unsafe { &*context.cast::<work::Work>() };
    let denied = match action {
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
