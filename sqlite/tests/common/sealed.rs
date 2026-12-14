use crate::common::catalog::STABLE_SQL;
use cartel_sqlite::runtime::{self, Error, Runtime};
use libsqlite3_sys::{SQLITE_OK, sqlite3_config};
use std::{path, ptr};

fn has_opt(opt: &std::ffi::CStr) -> bool {
    unsafe { libsqlite3_sys::sqlite3_compileoption_used(opt.as_ptr()) != 0 }
}

extern "C" fn reject(_: *mut std::ffi::c_void) -> std::ffi::c_int {
    libsqlite3_sys::SQLITE_ERROR
}

type Commands<'a> = &'a [&'a std::ffi::CStr];
type Fixture<'a> = (&'a path::Path, Commands<'a>, Commands<'a>, &'a str);

fn initialize((path, before, after, _): Fixture<'_>) -> Result<(), std::ffi::NulError> {
    let path = std::ffi::CString::new(path.as_os_str().as_encoded_bytes())?;
    let mut db = ptr::null_mut();
    assert_eq!(
        unsafe { libsqlite3_sys::sqlite3_open(path.as_ptr(), &mut db) },
        SQLITE_OK
    );
    for cmd in before.iter().chain(STABLE_SQL).chain(after) {
        assert_eq!(
            unsafe {
                libsqlite3_sys::sqlite3_exec(
                    db,
                    cmd.as_ptr(),
                    None,
                    ptr::null_mut(),
                    ptr::null_mut(),
                )
            },
            SQLITE_OK
        );
    }
    assert_eq!(unsafe { libsqlite3_sys::sqlite3_close(db) }, SQLITE_OK);
    assert_eq!(unsafe { libsqlite3_sys::sqlite3_shutdown() }, SQLITE_OK);
    Ok(())
}

pub(crate) fn try_setup(fixtures: &[Fixture<'_>]) -> Result<Runtime, Error> {
    let permit = unsafe { runtime::raw::Permit::exclusive() };
    for &fixture @ (_, _, _, label) in fixtures {
        assert_eq!(initialize(fixture), Ok(()), "{label}");
    }
    Runtime::install(permit)
}

pub(crate) fn try_profile() -> Result<Option<Runtime>, Error> {
    let expected = if has_opt(c"ENABLE_MEMORY_MANAGEMENT") {
        Some(Error::GlobalCache)
    } else if !has_opt(c"DISABLE_PAGECACHE_OVERFLOW_STATS") {
        Some(Error::CacheStats)
    } else if has_opt(c"ENABLE_STMTVTAB") {
        Some(Error::StatementVtab)
    } else if has_opt(c"OMIT_WSD") {
        Some(Error::WritableStatic)
    } else if has_opt(c"ENABLE_SQLLOG") {
        Some(Error::StatementLog)
    } else {
        None
    };
    assert_eq!(
        unsafe { sqlite3_config(libsqlite3_sys::SQLITE_CONFIG_URI, 1) },
        SQLITE_OK
    );
    let mut methods = libsqlite3_sys::sqlite3_pcache_methods2 {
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
    assert_eq!(
        unsafe { sqlite3_config(libsqlite3_sys::SQLITE_CONFIG_GETPCACHE2, &raw mut methods) },
        SQLITE_OK
    );
    methods.xInit = Some(reject);
    assert_eq!(
        unsafe { sqlite3_config(libsqlite3_sys::SQLITE_CONFIG_PCACHE2, &raw const methods) },
        SQLITE_OK
    );
    let mut pages = [u64::MAX; 64];
    assert_eq!(
        unsafe {
            sqlite3_config(
                libsqlite3_sys::SQLITE_CONFIG_PAGECACHE,
                pages.as_mut_ptr().cast::<std::ffi::c_void>(),
                size_of_val(&pages) as std::ffi::c_int,
                1,
            )
        },
        SQLITE_OK
    );
    let result = try_setup(&[]);
    if let Some(error) = expected {
        assert_eq!(result.err(), Some(error));
        assert_eq!(
            unsafe { sqlite3_config(libsqlite3_sys::SQLITE_CONFIG_URI, 0) },
            SQLITE_OK
        );
        return Ok(None);
    }
    let rt = result?;
    assert_eq!(pages[0], u64::MAX);
    Ok(Some(rt))
}
