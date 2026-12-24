use crate::{conn::sealed::program, value};
use std::{cell, marker, ptr};

/// a value of the row that a statement stands on
#[repr(transparent)]
pub(super) struct Datum<'l>(
    ptr::NonNull<libsqlite3_sys::sqlite3_value>,
    marker::PhantomData<&'l mut program::Program>,
);

impl Datum<'_> {
    const fn again(&mut self) -> Datum<'_> {
        Datum(self.0, marker::PhantomData)
    }
}

/// a value of a row stays on the thread of its connection
///
/// ```compile_fail,E0277
/// fn send<T: Send>(_: T) {}
/// fn away(field: sqlite::Field<'_>) {
///     send(field);
/// }
/// ```
pub struct Field<'l> {
    row: program::Live<'l>,
    room: &'l cell::Cell<u32>,
    value: Datum<'l>,
    kind: i32,
}

impl<'l> Field<'l> {
    pub(super) fn new(
        row: program::Live<'l>,
        room: &'l cell::Cell<u32>,
        mut value: Datum<'l>,
    ) -> Self {
        use crate::conn::sealed::calls::sqlite3_value_type;
        Self {
            row,
            room,
            kind: sqlite3_value_type(value.again()),
            value,
        }
    }

    pub(crate) const fn is_null(&self) -> bool {
        use libsqlite3_sys::SQLITE_NULL;
        self.kind == SQLITE_NULL
    }

    fn check(&self, expected: crate::Class) -> Result<(), value::Cause> {
        if self.kind == expected.code() {
            Ok(())
        } else {
            Err(self.wrong(expected))
        }
    }

    #[cold]
    fn wrong(&self, expected: crate::Class) -> value::Cause {
        match crate::Class::of(self.kind) {
            Some(actual) => value::Cause::Type { expected, actual },
            None => value::Cause::Null,
        }
    }

    pub fn integer(self) -> Result<i64, value::Cause> {
        use crate::conn::sealed::calls::sqlite3_value_int64;
        self.check(crate::Class::Integer)?;
        Ok(sqlite3_value_int64(self.value))
    }

    pub(crate) fn whole<N: TryFrom<i64>>(self) -> Result<N, value::Cause> {
        let n = self.integer()?;
        N::try_from(n).map_err(|_wide| value::Cause::Range(n))
    }

    pub fn real(self) -> Result<f64, value::Cause> {
        use crate::conn::sealed::calls::sqlite3_value_double;
        self.check(crate::Class::Real)?;
        Ok(sqlite3_value_double(self.value))
    }

    pub fn text(self) -> Result<&'l str, value::Cause> {
        use o3::data::bytes::text::Str;
        self.check(crate::Class::Text)?;
        match Str::new(self.bytes::<true>()?) {
            Ok(text) => Ok(text.text()),
            Err(error) => Err(value::Cause::Text(error.valid_up_to())),
        }
    }

    pub fn blob(self) -> Result<&'l [u8], value::Cause> {
        self.check(crate::Class::Blob)?;
        self.bytes::<false>()
    }

    fn bytes<const TEXT: bool>(mut self) -> Result<&'l [u8], value::Cause> {
        use crate::conn::sealed::calls::sqlite3_value_bytes;
        let len = sqlite3_value_bytes(self.value.again()) as u32;
        let left = self.room.get().checked_sub(len);
        self.room
            .set(left.ok_or(value::Cause::Bytes(len as usize))?);
        let start = if TEXT {
            use crate::conn::sealed::calls::sqlite3_value_text;
            sqlite3_value_text(self.value)
        } else {
            use crate::conn::sealed::calls::sqlite3_value_blob;
            sqlite3_value_blob(self.value)
        };
        let Some(start) = start else {
            use crate::conn::sealed::calls::{sqlite3_db_handle, sqlite3_errcode};
            use libsqlite3_sys::SQLITE_NOMEM;
            if sqlite3_errcode(sqlite3_db_handle(self.row)) == SQLITE_NOMEM {
                return Err(value::Cause::Memory);
            }
            return Ok(&[]);
        };
        // SAFETY: SQLite keeps the `len` bytes until the row goes, the value was given up and nothing converts it
        Ok(unsafe {
            use std::slice::from_raw_parts;
            from_raw_parts(start.as_ptr(), len as usize)
        })
    }
}
