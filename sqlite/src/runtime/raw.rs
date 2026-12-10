use crate::{
    api::stmt,
    catalogs, retry,
    runtime::{self, Error, local},
    sys,
};
use dope_core::driver::storage;
use std::{cell, mem, ptr};

#[repr(C, align(64))]
pub(in crate::runtime) struct Unit {
    bytes: [mem::MaybeUninit<u8>; Span::ALIGNMENT],
}

pub(crate) struct Span {
    base: ptr::NonNull<u8>,
    bytes: usize,
}

/// Exclusive native configuration lasts for the process once installation starts, even if it fails; copying or dropping `Runtime` does not release it.
///
/// Native handles must remain exclusively owned by their originating worker until release; raw calls and other wrappers must preserve this custody and Cartel's admitted execution.
///
/// After installation, callers must not reconfigure or replace the allocator, page cache, VFS or callbacks, enable URI interpretation, shared caches or native workers, or install unaudited extensions.
#[must_use]
pub struct Permit(());

impl Permit {
    /// # Safety
    /// SQLite must be uninitialized, and no other thread may call SQLite until this permit is consumed by `Runtime::install` and that call returns; the caller must uphold [`Permit`]'s process-lifetime custody contract.
    /// The initial default VFS, mutex methods, logging callbacks and auto-extension registry must belong to the audited native implementation without unaudited callbacks or extensions; page-cache tables replaced without execution may already be installed.
    pub unsafe fn exclusive() -> Self {
        Self(())
    }

    pub(super) fn initialize(self) -> Result<(), Error> {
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
}

fn has_option(option: &std::ffi::CStr) -> bool {
    // SAFETY: in any phase, SQLite only compares this live NUL-terminated name with its static option table.
    unsafe { libsqlite3_sys::sqlite3_compileoption_used(option.as_ptr()) != 0 }
}

pub(super) fn allocate<'d, I: catalogs::Catalog>(
    layout: &runtime::Layout<'_, I>,
    context: storage::Context<'_, 'd>,
) -> Result<(retry::Retry<'d>, stmt::raw::Storage<I>, local::Buffers), Error> {
    let (config, bytes, look) = layout.dimensions();
    let mut memory =
        runtime::Memory::try_new(bytes / Span::ALIGNMENT, ()).map_err(Error::Allocation)?;
    let retry = if config.work.is_timed() {
        retry::Retry::timed(context.timer().try_alarm().map_err(Error::TimerCapacity)?)
    } else {
        retry::Retry::yielding()
    };
    let base = ptr::NonNull::from_mut(&mut *memory).cast();
    let row_len = config.result_bytes();
    let stmts = row_len.next_multiple_of(Span::ALIGNMENT);
    let aside = look.bytes().next_multiple_of(Span::ALIGNMENT);
    let buffers = local::Buffers {
        rows: cell::UnsafeCell::new(Span::new(base, 0, row_len)),
        lookaside: (Span::new(base, bytes - aside, aside), look),
        _memory: memory,
    };
    // SAFETY: the layout reserves the aligned count followed by this catalog's statement slots.
    let slots = unsafe { stmt::raw::Storage::new(base.add(stmts).cast()) };
    Ok((retry, slots, buffers))
}

impl Span {
    pub(crate) const ALIGNMENT: usize = 64;

    fn new(base: ptr::NonNull<u8>, start: usize, bytes: usize) -> Self {
        // SAFETY: the checked layout bounds every partition start by the full allocation size.
        let base = unsafe { base.add(start) };
        Self { base, bytes }
    }

    pub(crate) const fn len(&self) -> usize {
        self.bytes
    }

    pub(crate) const fn base(&self) -> ptr::NonNull<u8> {
        self.base
    }
}

const _: () = {
    assert!(mem::size_of::<Unit>() == Span::ALIGNMENT);
    assert!(mem::align_of::<Unit>() == Span::ALIGNMENT);
};
