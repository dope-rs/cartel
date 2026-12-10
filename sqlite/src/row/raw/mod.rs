mod decode;
mod reader;
mod retainer;

pub use decode::Decode;
#[doc(hidden)]
pub use reader::Reader;
#[doc(hidden)]
pub use retainer::Retainer;

use crate::row::Kind;
use crate::sys;
use o3::base::num::bounded;
use std::{mem, ptr, slice};

/// # Safety
/// Read only the admitted span. On success consume exactly `N_COLS`, on error at most that many.
/// The returned value must be independent of SQLite's row. `Description` must match the projection.
pub unsafe trait Scalar: Copy {
    const N_COLS: usize = 1;
    type Description;
    fn read(row: &mut Reader<'_>) -> Result<Self, crate::Error>;
}

pub(in crate::row) fn remaining(left: usize, bytes: usize) -> Result<usize, crate::Error> {
    left.checked_sub(bytes).ok_or(crate::Error::RowBytes {
        required: bytes,
        available: left,
    })
}

unsafe extern "C" {
    fn sqlite3_column_type(
        stmt: *mut libsqlite3_sys::sqlite3_stmt,
        column: i32,
    ) -> bounded::raw::NonZeroU32<1, 5>;
}

/// # Safety
/// The statement retains its current row and the admitted column.
/// The admitted SQLite 3.54.1 returns storage classes 1..=5 through its native i32 ABI.
pub(crate) unsafe fn kind(stmt: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>, column: i32) -> Kind {
    // SAFETY: the five native storage classes are exactly Kind's discriminants.
    unsafe { mem::transmute::<u8, Kind>(sqlite3_column_type(stmt.as_ptr(), column).get() as u8) }
}

/// # Safety
/// The live column must be admitted as TEXT when `TEXT` is set or BLOB otherwise.
/// Its materialized bytes must remain valid throughout `'row`. SQLite reports their nonnegative length.
pub(crate) unsafe fn bytes<'row, const TEXT: bool>(
    stmt: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>,
    column: i32,
) -> Result<&'row [u8], crate::Error> {
    let stmt = stmt.as_ptr();
    // SAFETY: the caller admitted this live column and its class.
    let pointer = unsafe {
        if TEXT {
            libsqlite3_sys::sqlite3_column_text(stmt, column)
        } else {
            libsqlite3_sys::sqlite3_column_blob(stmt, column).cast()
        }
    };
    if pointer.is_null() {
        // SAFETY: the live statement retains its open connection.
        let code = sys::Code::new(unsafe {
            libsqlite3_sys::sqlite3_extended_errcode(libsqlite3_sys::sqlite3_db_handle(stmt))
        });
        if !TEXT && code.primary() != libsqlite3_sys::SQLITE_NOMEM {
            return Ok(&[]);
        }
        let action = if TEXT {
            sys::Action::ColumnText
        } else {
            sys::Action::ColumnBlob
        };
        return Err(crate::Error::Sqlite { action, code });
    }
    // SAFETY: SQLite reports the length of the nonnull value it materialized above, which the caller keeps for `'row`.
    Ok(unsafe {
        let len = libsqlite3_sys::sqlite3_column_bytes(stmt, column);
        slice::from_raw_parts(pointer, len as usize)
    })
}
