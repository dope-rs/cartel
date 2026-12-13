use crate::api::{stmt, work};
use crate::sys;
use o3::buffer::write::{self, Sink as _, consume};
use std::num::{NonZeroI32, NonZeroU32};
use std::{fmt, mem::MaybeUninit, result};

#[derive(Clone, Copy)]
pub(crate) struct Sql<'a> {
    bytes: &'a [u8],
}

#[derive(Clone, Copy)]
pub(crate) enum Control {
    Save(NonZeroU32),
    Rewind(NonZeroU32),
    Release(NonZeroU32),
}

impl Control {
    pub(super) fn sql(self, buffer: &mut [u8; 24]) -> Sql<'_> {
        let (text, mut depth) = match self {
            Self::Save(n) => (b"  SAVEPOINT p0000000000\0", n.get()),
            Self::Rewind(n) => (b"ROLLBACK TO p0000000000\0", n.get()),
            Self::Release(n) => (b"    RELEASE p0000000000\0", n.get()),
        };
        *buffer = *text;
        for digit in buffer.iter_mut().rev().skip(1).take(10) {
            *digit = b'0' + (depth % 10) as u8;
            depth /= 10;
        }
        Sql { bytes: buffer }
    }
}

impl<'sql> From<stmt::CatalogSql<'sql>> for Sql<'sql> {
    fn from(sql: stmt::CatalogSql<'sql>) -> Self {
        Self { bytes: sql.bytes() }
    }
}

pub(crate) enum PrepareError {
    Native(sys::Fault),
    Missing(u32),
    Tail(u32),
    Window { delta: usize, len: usize },
}

#[derive(Clone, Copy)]
pub(crate) struct Commands<'sql>(&'sql [&'sql str]);

impl<'sql> Commands<'sql> {
    pub(crate) const EMPTY: Self = Self(&[]);

    pub(crate) const fn try_new(sql: &'sql [&'sql str]) -> Result<(Self, usize), crate::Error> {
        let mut bytes = 0;
        let mut rest = sql;
        while let Some((text, tail)) = rest.split_first() {
            if let Err(error) = Sql::new(text) {
                return Err(error);
            }
            if bytes < text.len() {
                bytes = text.len();
            }
            rest = tail;
        }
        Ok((Self(sql), bytes))
    }

    pub(crate) fn split_first(self) -> Option<(Sql<'sql>, Self)> {
        let (text, rest) = self.0.split_first()?;
        Some((
            Sql {
                bytes: text.as_bytes(),
            },
            Self(rest),
        ))
    }

    pub(crate) fn is_empty(self) -> bool {
        self.0.is_empty()
    }
}

impl<'a> Sql<'a> {
    pub(crate) const BEGIN: Self = Self::fixed(c"BEGIN");
    pub(crate) const IMMEDIATE: Self = Self::fixed(c"BEGIN IMMEDIATE");
    pub(crate) const EXCLUSIVE: Self = Self::fixed(c"BEGIN EXCLUSIVE");
    pub(crate) const ROLLBACK: Self = Self::fixed(c"ROLLBACK");
    pub(crate) const TEMP_FILE: Self = Self::fixed(c"PRAGMA temp_store=FILE");
    pub(crate) const TEMP_STORE: Self = Self::fixed(c"PRAGMA temp_store");
    pub(crate) const MMAP_OFF: Self = Self::fixed(c"PRAGMA mmap_size=0");
    pub(crate) const MAIN_CACHE: Self = Self::fixed(c"PRAGMA cache_size");
    pub(crate) const TEMP_CACHE: Self = Self::fixed(c"PRAGMA temp.cache_size");
    pub(crate) const DELETE: Self = Self::fixed(c"PRAGMA journal_mode=DELETE");
    pub(crate) const WAL: Self = Self::fixed(c"PRAGMA journal_mode=WAL");

    pub(crate) const fn fixed(text: &'a std::ffi::CStr) -> Self {
        let bytes = text.to_bytes_with_nul();
        assert!(bytes.len() <= i32::MAX as usize);
        Self { bytes }
    }

    pub(crate) const fn new(text: &'a str) -> result::Result<Self, crate::Error> {
        let bytes = text.as_bytes();
        if let Err(error) = Self::check_nul(bytes) {
            return Err(error);
        }
        if bytes.len() > i32::MAX as usize {
            return Err(crate::Error::PrepareSqlBytes {
                actual: bytes.len(),
            });
        }
        Ok(Self { bytes })
    }

    pub(in crate::engine) const fn check_nul(bytes: &[u8]) -> Result<(), crate::Error> {
        match std::ffi::CStr::from_bytes_until_nul(bytes) {
            Ok(prefix) => Err(crate::Error::StatementNul {
                offset: prefix.count_bytes(),
            }),
            Err(_) => Ok(()),
        }
    }

    pub(super) const fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    pub(in crate::engine) fn pragma(
        work: &work::Work,
        buffer: &'a mut [MaybeUninit<u8>; 96],
        name: &std::ffi::CStr,
        value: i64,
    ) -> Result<Self, sys::Failure> {
        let capacity = buffer.len();
        let mut output = write::raw::Slice::uninit(buffer);
        let mut digits = fmt::NumBuffer::new();
        let number = value.format_into(&mut digits);
        output
            .write_slices([b"PRAGMA ", name.to_bytes(), b"=", number.as_bytes(), b"\0"])
            .map_err(|error: consume::Error| {
                let (added, free) = error.into_parts();
                work.charge::<2>();
                crate::Error::PragmaBytes {
                    start: capacity - free,
                    added: added.get(),
                }
            })?;
        Ok(Self {
            bytes: output.into_mut(),
        })
    }
}

const STAMP: &[u8; 37] = b"PRAGMA main.user_version=+0000000000\0";

/// Installs a previously unversioned database in the catalog transaction.
pub struct Schema<'sql> {
    pub(crate) version: NonZeroI32,
    pub(crate) ddl: Commands<'sql>,
    pub(crate) max_bytes: usize,
    stamp: [u8; STAMP.len()],
}

impl<'sql> Schema<'sql> {
    pub(crate) const READ: Sql<'sql> = Sql::fixed(c"PRAGMA main.user_version");

    pub const fn from_zero(
        version: NonZeroI32,
        ddl: &'sql [&'sql str],
    ) -> Result<Self, crate::Error> {
        let (ddl, bytes) = match Commands::try_new(ddl) {
            Ok(parts) => parts,
            Err(error) => return Err(error),
        };
        let mut stamp = *STAMP;
        let mut digits = version.get().unsigned_abs();
        let length = stamp.len() - 1;
        let mut end = length;
        while digits != 0 {
            end -= 1;
            stamp[end] = b'0' + (digits % 10) as u8;
            digits /= 10;
        }
        if version.get() < 0 {
            stamp[Self::READ.bytes.len()] = b'-';
        }
        Ok(Self {
            version,
            ddl,
            max_bytes: if bytes > length { bytes } else { length },
            stamp,
        })
    }

    pub(crate) const fn stamp(&self) -> Sql<'_> {
        Sql { bytes: &self.stamp }
    }
}

impl From<PrepareError> for sys::Failure {
    fn from(error: PrepareError) -> Self {
        match error {
            PrepareError::Native(fault) => Self::Native(fault),
            PrepareError::Missing(bytes) => crate::Error::StatementMissing {
                bytes: bytes as usize,
            }
            .into(),
            PrepareError::Tail(offset) => crate::Error::StatementTail {
                offset: offset as usize,
            }
            .into(),
            PrepareError::Window { delta, len } => {
                crate::Error::StatementWindow { delta, len }.into()
            }
        }
    }
}
