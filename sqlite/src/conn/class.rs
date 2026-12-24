/// the four kinds of values that SQLite stores
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    Integer,
    Real,
    Text,
    Blob,
}

impl Class {
    pub(crate) const fn code(self) -> i32 {
        use libsqlite3_sys::{SQLITE_BLOB, SQLITE_FLOAT, SQLITE_INTEGER, SQLITE_TEXT};
        match self {
            Self::Integer => SQLITE_INTEGER,
            Self::Real => SQLITE_FLOAT,
            Self::Text => SQLITE_TEXT,
            Self::Blob => SQLITE_BLOB,
        }
    }

    pub(crate) fn of(code: i32) -> Option<Self> {
        let all = [Self::Integer, Self::Real, Self::Text, Self::Blob];
        all.into_iter().find(|class| class.code() == code)
    }
}
