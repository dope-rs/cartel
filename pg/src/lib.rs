mod error;
pub use error::Error;

pub mod api;
pub mod expr;
pub mod port;
pub mod protocol;
pub mod reply;
pub mod schema;
pub mod scram;

use api::sql::Timeout;
use cartel_core::Bytes;
use cartel_core::reply::{retain, usage::Counted};
use o3::buffer::{hold, storage};
use o3::{alloc, base::marker::ThreadBound};
use port::replies;
use protocol::{
    Reason,
    value::{decode::Column, encode::Param},
};
use schema::{
    Field, desc,
    retained::{Input, Store, Value, keep_text},
};
use std::{mem, ops};

pub use cartel_core::deadline::RequestPhase;
pub use cartel_core::{sql, sql::Rows};
pub use cartel_gen::pg_database;
pub use dope::core::executor::task::Fiber;
pub use o3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Timestamp(pub i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct TimestampTz(pub i64);

#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Date(pub i32);

type ReplyRow<'d> = replies::Row<storage::Shared<hold::Owner<'d>>>;
type Node<'p, 'd> = retain::raw::Node<'p, 'd, ReplyRow<'d>, Counted>;

type TextStorage = (String, ThreadBound);

fn take_text(source: &mut String) -> TextStorage {
    if source.is_empty() {
        *source = String::new();
    }
    (mem::take(source), ThreadBound::NEW)
}

#[cartel_gen::pg_text(desc::Target::String)]
pub struct Text<S = String>(Value<S>);

#[cartel_gen::pg_text(desc::Target::Exact(desc::JSONB))]
pub struct Jsonb<S = String>(Value<S>);

#[cartel_gen::pg_text(desc::Target::Ltree)]
pub struct Ltree<S = String>(Value<S>);

/// An owned PostgreSQL identifier used by operations that retain its name.
pub struct Identifier(TextStorage);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParseError {
    Empty,
    Nul { position: usize },
    Storage(alloc::Exhausted),
}

impl TryFrom<&mut String> for Identifier {
    type Error = ParseError;

    fn try_from(value: &mut String) -> Result<Self, Self::Error> {
        if value.is_empty() {
            return Err(ParseError::Empty);
        }
        if let Some(position) = value.as_bytes().iter().position(|byte| *byte == 0) {
            return Err(ParseError::Nul { position });
        }
        Ok(Self(take_text(value)))
    }
}

impl ops::Deref for Identifier {
    type Target = str;

    fn deref(&self) -> &str {
        self.0.0.as_str()
    }
}

impl AsRef<str> for Identifier {
    fn as_ref(&self) -> &str {
        self.0.0.as_str()
    }
}
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Uuid(pub [u8; 16]);

impl Uuid {
    pub const NIL: Self = Self([0u8; 16]);

    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub const fn into_bytes(self) -> [u8; 16] {
        self.0
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

/// Credentials cannot be formatted as a whole.
///
pub struct Config {
    user: String,
    password: Password,
    database: String,
    search_path: Option<Identifier>,
    statement_timeout: Option<Timeout>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigField {
    User,
    Password,
    Database,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigError {
    Nul { field: ConfigField, position: usize },
    PasswordCapacity,
    Allocation(alloc::Error),
}

pub(crate) use scram::Password;

impl Config {
    pub fn new(user: String, password: String, database: String) -> Result<Self, ConfigError> {
        let mut password = Password::new(password);
        Self::without_nul(ConfigField::User, user.as_bytes())?;
        let bytes = password.as_bytes();
        let prepare = bytes.iter().any(|byte| !matches!(byte, b' '..=b'~'));
        if prepare {
            Self::without_nul(ConfigField::Password, bytes)?;
        }
        Self::without_nul(ConfigField::Database, database.as_bytes())?;
        if prepare {
            password.try_prepare()?;
        }
        Ok(Self {
            user,
            password,
            database,
            search_path: None,
            statement_timeout: Some(Timeout::DEFAULT),
        })
    }

    pub fn search_path(mut self, schema: Identifier) -> Self {
        self.search_path = Some(schema);
        self
    }

    /// Sets each connection's statement timeout. `None` inherits the server setting.
    pub fn stmt_timeout(mut self, timeout: impl Into<Option<Timeout>>) -> Self {
        self.statement_timeout = timeout.into();
        self
    }

    pub(crate) fn password(&self) -> &Password {
        &self.password
    }

    fn without_nul(field: ConfigField, value: &[u8]) -> Result<(), ConfigError> {
        match value.iter().position(|byte| *byte == 0) {
            Some(position) => Err(ConfigError::Nul { field, position }),
            None => Ok(()),
        }
    }
}

const _: () = assert!(mem::size_of::<Password>() == mem::size_of::<String>());
