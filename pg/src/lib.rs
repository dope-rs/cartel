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
use api::traits::Sealed;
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
use std::{
    fmt, mem,
    ops::{self, Bound, RangeBounds},
};

pub use cartel_core::deadline::RequestPhase;
pub use cartel_core::{sql, sql::Rows};
pub use cartel_gen::pg_database;
pub use dope::core::executor::task::Fiber;
pub use o3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub struct Timestamp(pub i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct TimestampTz(pub i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub struct Date(pub i32);

/// A native binary parameter for a statically specified PostgreSQL type OID.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Binary<const OID: u32, B>(pub B);

/// A PostgreSQL integer range, including the distinct empty range.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Range<T> {
    Empty,
    Bounds(Bound<T>, Bound<T>),
}

impl<T: Copy> Range<T> {
    pub fn new(bounds: impl RangeBounds<T>) -> Self {
        Self::Bounds(
            bounds.start_bound().map(|&v| v),
            bounds.end_bound().map(|&v| v),
        )
    }
}

type ReplyRow<'d> = replies::Row<storage::Shared<hold::Owner<'d>>>;
type Node<'p, 'd> = retain::raw::Node<'p, 'd, ReplyRow<'d>, Counted>;

fn owned_text(value: String) -> Value<String> {
    Value::from(if value.is_empty() {
        String::new()
    } else {
        value
    })
}

#[cartel_gen::pg_text(String)]
pub struct Text<S = String>(Value<S>);

#[cartel_gen::pg_text(Jsonb)]
pub struct Jsonb<S = String>(Value<S>);

#[cartel_gen::pg_text(Ltree)]
#[derive(Clone, Hash)]
pub struct Ltree<S = String>(Value<S>);

impl Default for Ltree {
    fn default() -> Self {
        Self(Value::from(String::new()))
    }
}

/// An owned PostgreSQL identifier used by operations that retain its name.
pub struct Identifier((String, ThreadBound));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParseError {
    Empty,
    Nul { position: usize },
}

pub trait Name: Sealed + AsRef<str> {
    #[doc(hidden)]
    fn try_name(&self) -> Result<&str, ParseError> {
        let value = self.as_ref();
        if value.is_empty() {
            return Err(ParseError::Empty);
        }
        if let Some(position) = value.bytes().position(|byte| byte == 0) {
            return Err(ParseError::Nul { position });
        }
        Ok(value)
    }
}

impl Name for str {}
impl Name for String {}
impl<T: Name + ?Sized> Name for &T {
    fn try_name(&self) -> Result<&str, ParseError> {
        T::try_name(self)
    }
}
impl Name for Identifier {
    fn try_name(&self) -> Result<&str, ParseError> {
        Ok(self)
    }
}

impl TryFrom<&mut String> for Identifier {
    type Error = ParseError;

    fn try_from(value: &mut String) -> Result<Self, Self::Error> {
        value.try_name()?;
        Ok(Self((mem::take(value), ThreadBound::NEW)))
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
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

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(Value::hex(&self.0).as_str())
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
        Self::without_nul(ConfigField::User, user.as_bytes(), 0)?;
        let bytes = password.as_bytes();
        let prepare = bytes.iter().position(|byte| !matches!(byte, b' '..=b'~'));
        if let Some(start) = prepare {
            Self::without_nul(ConfigField::Password, bytes, start)?;
        }
        Self::without_nul(ConfigField::Database, database.as_bytes(), 0)?;
        if prepare.is_some() {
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

    pub fn try_schema(self, schema: impl Name + Into<String>) -> Result<Self, ParseError> {
        schema.try_name()?;
        Ok(self.search_path(Identifier((schema.into(), ThreadBound::NEW))))
    }

    /// Sets each connection's statement timeout. `None` inherits the server setting.
    pub fn stmt_timeout(mut self, timeout: impl Into<Option<Timeout>>) -> Self {
        self.statement_timeout = timeout.into();
        self
    }

    pub(crate) fn password(&self) -> &Password {
        &self.password
    }

    fn without_nul(field: ConfigField, value: &[u8], start: usize) -> Result<(), ConfigError> {
        match value
            .iter()
            .enumerate()
            .skip(start)
            .find(|entry| *entry.1 == 0)
        {
            Some((position, _)) => Err(ConfigError::Nul { field, position }),
            None => Ok(()),
        }
    }
}

const _: () = assert!(mem::size_of::<Password>() == mem::size_of::<String>());
