use crate::{options, runtime, sys};
use std::{mem, time};

#[derive(Debug)]
pub enum Error {
    Catalog(crate::Error),
    ParameterItemsZero,
    ParameterItems {
        actual: usize,
    },
    ParameterBytesZero,
    ScanRowsZero,
    RowBytesZero,
    RowBytes {
        actual: usize,
    },
    CollectRows {
        actual: usize,
        maximum: usize,
    },
    CollectBytes {
        actual: usize,
        required: usize,
    },
    StatementBytes {
        actual: usize,
        maximum: usize,
    },
    MainCacheBytes {
        actual: usize,
    },
    MainCacheInteger {
        actual: usize,
    },
    TemporaryCacheBytes {
        actual: usize,
    },
    TemporaryCacheInteger {
        actual: usize,
    },
    Contention {
        operation: Operation,
        interval: time::Duration,
        window: time::Duration,
    },
    Runtime(runtime::Error),
}

impl From<runtime::Error> for Error {
    fn from(error: runtime::Error) -> Self {
        Self::Runtime(error)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Operation {
    Open,
    Call,
}

pub struct Target<'sql> {
    input: Input<'sql>,
    sql_bytes: usize,
}

impl<'sql> Target<'sql> {
    pub(crate) fn new(
        _: runtime::Runtime,
        location: Location,
        options: options::OpenOptions,
    ) -> Self {
        Self {
            input: Input {
                location,
                options,
                commands: sys::Commands::EMPTY,
            },
            sql_bytes: 0,
        }
    }

    /// Runs parameterless, columnless commands before catalog preparation.
    /// Attaching validates only SQL text and does not open the database.
    pub fn commands(mut self, sql: &'sql [&'sql str]) -> Result<Self, crate::Error> {
        (self.input.commands, self.sql_bytes) = sys::Commands::try_new(sql)?;
        Ok(self)
    }

    pub fn plan<I: crate::Catalog>(
        self,
        limits: crate::Limits,
        memory: crate::Memory,
    ) -> Result<runtime::Layout<'sql, I>, Error> {
        let ddl = const {
            match I::SCHEMA {
                Some(schema) => schema.max_bytes,
                None => 0,
            }
        };
        runtime::Layout::try_new(self.input, self.sql_bytes.max(ddl), limits, memory)
    }
}

pub(crate) struct Input<'sql> {
    pub(crate) location: Location,
    pub(crate) options: options::OpenOptions,
    pub(crate) commands: sys::Commands<'sql>,
}

const _: () = {
    assert!(!mem::needs_drop::<Error>());
    assert!(mem::size_of::<Error>() <= 5 * mem::size_of::<usize>());
};

pub(crate) enum Location {
    File(sys::Filename),
    Memory,
}

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    File,
    Memory,
}

impl Location {
    pub(crate) const fn kind(&self) -> Kind {
        match self {
            Self::File(_) => Kind::File,
            Self::Memory => Kind::Memory,
        }
    }
}
