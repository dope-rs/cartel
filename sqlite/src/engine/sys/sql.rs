use crate::api::stmt;
use crate::sys;
use o3::buffer::write::{self, Sink as _, consume};
use std::num::NonZeroI32;
use std::{fmt, mem::MaybeUninit, result};

#[derive(Clone, Copy)]
pub(crate) struct Sql<'a> {
    bytes: &'a [u8],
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
    pub(crate) const ROLLBACK: Self = Self::fixed(c"ROLLBACK");
    pub(crate) const TEMP_FILE: Self = Self::fixed(c"PRAGMA temp_store=FILE");
    pub(crate) const TEMP_STORE: Self = Self::fixed(c"PRAGMA temp_store");
    pub(crate) const MMAP_SIZE: Self = Self::fixed(c"PRAGMA mmap_size");
    pub(crate) const MAIN_CACHE: Self = Self::fixed(c"PRAGMA cache_size");
    pub(crate) const TEMP_CACHE: Self = Self::fixed(c"PRAGMA temp.cache_size");
    pub(crate) const DELETE: Self = Self::fixed(c"PRAGMA journal_mode=DELETE");
    pub(crate) const WAL: Self = Self::fixed(c"PRAGMA journal_mode=WAL");

    const fn fixed(text: &'a std::ffi::CStr) -> Self {
        let bytes = text.to_bytes();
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

    pub(super) fn pragma(
        buffer: &'a mut [MaybeUninit<u8>; 96],
        name: &std::ffi::CStr,
        value: i64,
    ) -> Result<Self, crate::Error> {
        let capacity = buffer.len();
        let mut output = write::raw::Slice::uninit(buffer);
        let mut digits = fmt::NumBuffer::new();
        let number = value.format_into(&mut digits);
        output
            .write_slices([b"PRAGMA ", name.to_bytes(), b"=", number.as_bytes()])
            .map_err(|error: consume::Error| {
                let (added, free) = error.into_parts();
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

const STAMP: &[u8; 36] = b"PRAGMA main.user_version=+0000000000";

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
        let mut end = stamp.len();
        while digits != 0 {
            end -= 1;
            stamp[end] = b'0' + (digits % 10) as u8;
            digits /= 10;
        }
        if version.get() < 0 {
            stamp[Self::READ.bytes.len() + 1] = b'-';
        }
        Ok(Self {
            version,
            ddl,
            max_bytes: if bytes > STAMP.len() {
                bytes
            } else {
                STAMP.len()
            },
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
        }
    }
}
