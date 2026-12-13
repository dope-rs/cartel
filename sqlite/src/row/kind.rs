#[repr(u8)]
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Kind {
    Integer = libsqlite3_sys::SQLITE_INTEGER as u8,
    Real = libsqlite3_sys::SQLITE_FLOAT as u8,
    Text = libsqlite3_sys::SQLITE_TEXT as u8,
    Blob = libsqlite3_sys::SQLITE_BLOB as u8,
    Null = libsqlite3_sys::SQLITE_NULL as u8,
}
