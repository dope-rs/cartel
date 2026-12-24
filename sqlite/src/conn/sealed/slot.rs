use crate::{
    conn::sealed::{pad, program},
    value,
};

/// a bound argument, and whether SQLite holds bytes for it
pub struct Bound(bool);

impl Bound {
    pub(crate) const fn is_held(&self) -> bool {
        self.0
    }
}

enum Given<'a> {
    Copied(&'a [u8]),
    Fixed(&'static [u8]),
}

/// the place of an argument takes one value
///
/// ```compile_fail,E0382
/// # struct Pair(i64, i64);
/// # impl sqlite::sql::Input for Pair {
/// #     type Base = i64;
/// #     type Null = sqlite::sql::Required;
/// # }
/// impl sqlite::value::Param for Pair {
///     fn bind(&self, to: sqlite::Slot<'_>) -> Result<sqlite::Bound, sqlite::Error> {
///         to.integer(self.0)?;
///         to.integer(self.1)
///     }
/// }
/// ```
pub struct Slot<'a> {
    program: &'a mut program::Program,
    pad: &'a pad::Pad,
}

impl<'a> Slot<'a> {
    pub(crate) fn new(program: &'a mut program::Program, pad: &'a pad::Pad, at: i32) -> Self {
        pad.at.set(at);
        Self { program, pad }
    }

    fn done(self, code: i32, is_held: bool) -> Result<Bound, crate::Error> {
        use libsqlite3_sys::SQLITE_OK;
        if code == SQLITE_OK {
            Ok(Bound(is_held))
        } else {
            use crate::Action;
            Err(self.program.error(Action::Bind, code))
        }
    }

    pub fn null(self) -> Result<Bound, crate::Error> {
        use crate::conn::sealed::calls::sqlite3_bind_null;
        let code = sqlite3_bind_null(self.program.held(), self.pad.at.get());
        self.done(code, false)
    }

    pub fn integer(self, n: i64) -> Result<Bound, crate::Error> {
        use crate::conn::sealed::calls::sqlite3_bind_int64;
        let code = sqlite3_bind_int64(self.program.held(), self.pad.at.get(), n);
        self.done(code, false)
    }

    pub(crate) fn whole(self, n: i128) -> Result<Bound, crate::Error> {
        self.integer(i64::try_from(n).map_err(|_large| value::Cause::Large(n as u64))?)
    }

    pub fn real(self, x: f64) -> Result<Bound, crate::Error> {
        use crate::conn::sealed::calls::sqlite3_bind_double;
        if x.is_nan() {
            return Err(value::Cause::Nan.into());
        }
        let code = sqlite3_bind_double(self.program.held(), self.pad.at.get(), x);
        self.done(code, false)
    }

    pub fn text(self, text: &str) -> Result<Bound, crate::Error> {
        self.bytes::<true>(Given::Copied(text.as_bytes()))
    }

    pub fn blob(self, bytes: &[u8]) -> Result<Bound, crate::Error> {
        self.bytes::<false>(Given::Copied(bytes))
    }

    pub(crate) fn fixed<const TEXT: bool>(
        self,
        bytes: &'static [u8],
    ) -> Result<Bound, crate::Error> {
        self.bytes::<TEXT>(Given::Fixed(bytes))
    }

    fn bytes<const TEXT: bool>(self, bytes: Given<'_>) -> Result<Bound, crate::Error> {
        use libsqlite3_sys::{SQLITE_STATIC, SQLITE_TRANSIENT};
        let (Given::Copied(all) | Given::Fixed(all)) = bytes;
        if TEXT {
            use o3::data::bytes::text::Clean;
            Clean::read(all).map_err(value::Cause::Nul)?;
        }
        let (start, keep) = match bytes {
            Given::Fixed(_) => (all.as_ptr(), SQLITE_STATIC()),
            Given::Copied(_) => match self.pad.keep(all) {
                Some(start) => (start, SQLITE_STATIC()),
                None => (all.as_ptr(), SQLITE_TRANSIENT()),
            },
        };
        let (stmt, at, len) = (self.program.held(), self.pad.at.get(), all.len() as u64);
        // SAFETY: SQLite copies the `len` bytes at once, or they lie in the pad of its connection, or stand for good
        let code = unsafe {
            if TEXT {
                use crate::conn::sealed::calls::sqlite3_bind_text64;
                use libsqlite3_sys::SQLITE_UTF8;
                sqlite3_bind_text64(stmt, at, start, len, keep, SQLITE_UTF8 as u8)
            } else {
                use crate::conn::sealed::calls::sqlite3_bind_blob64;
                sqlite3_bind_blob64(stmt, at, start, len, keep)
            }
        };
        self.done(code, true)
    }
}
