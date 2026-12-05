use crate::sys;
use o3::buffer::write::{self, Sink as _, consume};
use std::{fmt, mem::MaybeUninit, result};

pub(crate) struct Sql<'a> {
    bytes: &'a [u8],
}

pub(crate) enum PrepareError {
    Native(sys::Fault),
    Missing(u32),
    Tail(u32),
}

pub(crate) struct Commands<'sql> {
    sql: &'sql [&'sql str],
    max_bytes: usize,
}

impl<'sql> Commands<'sql> {
    pub(crate) const EMPTY: Self = Self {
        sql: &[],
        max_bytes: 0,
    };

    pub(crate) fn try_new(sql: &'sql [&'sql str]) -> result::Result<Self, crate::Error> {
        let mut bytes = 0;
        for text in sql {
            bytes = bytes.max(Sql::new(text)?.bytes.len());
        }
        Ok(Self {
            sql,
            max_bytes: bytes,
        })
    }

    pub(crate) const fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Preserves the immutable list's SQL validation when splitting its head.
    pub(crate) fn split_first(&self) -> Option<(Sql<'sql>, Self)> {
        let (&text, sql) = self.sql.split_first()?;
        let first = Sql {
            bytes: text.as_bytes(),
        };
        Some((
            first,
            Self {
                sql,
                max_bytes: self.max_bytes,
            },
        ))
    }
}

impl<'a> Sql<'a> {
    pub(crate) fn new(text: &'a str) -> result::Result<Self, crate::Error> {
        let bytes = text.as_bytes();
        Self::check_nul(bytes)?;
        if bytes.len() > i32::MAX as usize {
            return Err(crate::Error::PrepareSqlBytes {
                actual: bytes.len(),
            });
        }
        Ok(Self { bytes })
    }

    fn check_nul(bytes: &[u8]) -> Result<(), crate::Error> {
        match bytes.iter().position(|byte| *byte == 0) {
            Some(offset) => Err(crate::Error::StatementNul { offset }),
            None => Ok(()),
        }
    }

    pub(super) const fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    pub(super) fn pragma(
        buffer: &'a mut [MaybeUninit<u8>; 96],
        name: &str,
        value: i64,
    ) -> Result<Self, crate::Error> {
        let capacity = buffer.len();
        let mut output = write::raw::Slice::uninit(buffer);
        let mut digits = fmt::NumBuffer::new();
        let number = value.unsigned_abs().format_into(&mut digits);
        let sign = if value.is_negative() {
            b"-".as_slice()
        } else {
            b""
        };
        output
            .write_slices([b"PRAGMA ", name.as_bytes(), b"=", sign, number.as_bytes()])
            .map_err(|error: consume::Error| {
                let (added, free) = error.into_parts();
                crate::Error::PragmaBytes {
                    start: capacity - free,
                    added: added.get(),
                }
            })?;
        let bytes = output.into_mut();
        Self::check_nul(bytes)?;
        Ok(Self { bytes })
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
