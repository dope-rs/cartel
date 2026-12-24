use crate::conn::sealed::{clock, db, field, name, program};
use std::ptr;

#[repr(i32)]
pub(super) enum Counter {
    Prepares = libsqlite3_sys::SQLITE_STMTSTATUS_REPREPARE,
}

// SAFETY: the signatures of sqlite3.h, and a safe one asks for nothing that its arguments do not prove
unsafe extern "C" {
    // SAFETY: it tells how SQLite was built
    pub(super) safe fn sqlite3_threadsafe() -> i32;

    // SAFETY: a connection is open and stays on its thread, and a name ends with a zero
    pub(super) safe fn sqlite3_db_readonly(conn: db::Conn<'_>, name: name::Name<'_>) -> i32;
    pub(super) safe fn sqlite3_txn_state(conn: db::Conn<'_>, name: Option<name::Name<'_>>) -> i32;
    pub(super) safe fn sqlite3_get_autocommit(conn: db::Conn<'_>) -> i32;
    pub(super) safe fn sqlite3_changes64(conn: db::Conn<'_>) -> i64;
    pub(super) safe fn sqlite3_total_changes64(conn: db::Conn<'_>) -> i64;
    pub(super) safe fn sqlite3_interrupt(conn: db::Conn<'_>);
    pub(super) safe fn sqlite3_errcode(conn: db::Conn<'_>) -> i32;
    pub(super) safe fn sqlite3_errmsg(conn: db::Conn<'_>)
    -> Option<ptr::NonNull<std::ffi::c_char>>;

    // SAFETY: a statement lives and stays on its thread
    pub(super) safe fn sqlite3_db_handle(stmt: program::Live<'_>) -> db::Conn<'_>;
    pub(super) safe fn sqlite3_bind_parameter_count(stmt: program::Live<'_>) -> i32;
    pub(super) safe fn sqlite3_column_count(stmt: program::Live<'_>) -> i32;
    pub(super) safe fn sqlite3_data_count(stmt: program::Live<'_>) -> i32;
    pub(super) safe fn sqlite3_stmt_readonly(stmt: program::Live<'_>) -> i32;
    pub(super) safe fn sqlite3_stmt_busy(stmt: program::Live<'_>) -> i32;
    pub(super) safe fn sqlite3_stmt_status(
        stmt: program::Live<'_>,
        what: Counter,
        reset: i32,
    ) -> i32;

    // SAFETY: nobody reads from the statement, and SQLite refuses a wrong place or a wrong moment itself
    pub(super) safe fn sqlite3_step(stmt: program::Held<'_>) -> i32;
    pub(super) safe fn sqlite3_reset(stmt: program::Held<'_>) -> i32;
    pub(super) safe fn sqlite3_bind_null(stmt: program::Held<'_>, at: i32) -> i32;
    pub(super) safe fn sqlite3_bind_int64(stmt: program::Held<'_>, at: i32, n: i64) -> i32;
    pub(super) safe fn sqlite3_bind_double(stmt: program::Held<'_>, at: i32, x: f64) -> i32;

    // SAFETY: a value stands, nobody else reads it, and it stays on its thread
    pub(super) safe fn sqlite3_value_type(value: field::Datum<'_>) -> i32;
    pub(super) safe fn sqlite3_value_int64(value: field::Datum<'_>) -> i64;
    pub(super) safe fn sqlite3_value_double(value: field::Datum<'_>) -> f64;
    pub(super) safe fn sqlite3_value_bytes(value: field::Datum<'_>) -> i32;
    pub(super) safe fn sqlite3_value_text(value: field::Datum<'_>) -> Option<ptr::NonNull<u8>>;
    pub(super) safe fn sqlite3_value_blob(value: field::Datum<'_>) -> Option<ptr::NonNull<u8>>;

    pub(super) fn sqlite3_config(what: i32, ...) -> i32;
    pub(super) fn sqlite3_open_v2(
        name: name::Name<'_>,
        conn: &mut Option<ptr::NonNull<libsqlite3_sys::sqlite3>>,
        flags: i32,
        vfs: Option<name::Name<'_>>,
    ) -> i32;
    pub(super) fn sqlite3_db_config(conn: db::Conn<'_>, what: i32, ...) -> i32;
    pub(super) fn sqlite3_progress_handler(
        conn: db::Conn<'_>,
        every: i32,
        ask: Option<extern "C" fn(&clock::Clock) -> i32>,
        clock: *const std::ffi::c_void,
    );
    pub(super) fn sqlite3_close(conn: db::Conn<'_>) -> i32;
    pub(super) fn sqlite3_prepare_v2(
        conn: db::Conn<'_>,
        sql: *const u8,
        len: i32,
        program: &mut Option<program::Program>,
        tail: &mut *const u8,
    ) -> i32;
    pub(super) fn sqlite3_finalize(stmt: program::Held<'_>) -> i32;
    pub(super) fn sqlite3_clear_bindings(stmt: program::Held<'_>) -> i32;
    pub(super) fn sqlite3_bind_text64(
        stmt: program::Held<'_>,
        at: i32,
        text: *const u8,
        len: u64,
        keep: libsqlite3_sys::sqlite3_destructor_type,
        encoding: u8,
    ) -> i32;
    pub(super) fn sqlite3_bind_blob64(
        stmt: program::Held<'_>,
        at: i32,
        bytes: *const u8,
        len: u64,
        keep: libsqlite3_sys::sqlite3_destructor_type,
    ) -> i32;
    pub(super) fn sqlite3_column_value(stmt: program::Live<'_>, column: i32) -> field::Datum<'_>;
}
