pub mod list;
pub(crate) mod numeric;
pub mod reply;

use crate::Bytes;
use std::ops::Deref;

pub struct Text<'a, 'd, const OK: bool>(pub(crate) Bytes<'a, 'd>);

impl<'a, 'd, const OK: bool> Text<'a, 'd, OK> {
    pub(crate) const EXPECTED: reply::Expectation = if OK {
        reply::Expectation::Status
    } else {
        reply::Expectation::TypeName
    };

    pub fn into_bytes(self) -> Bytes<'a, 'd> {
        self.0
    }
}

impl<const OK: bool> AsRef<[u8]> for Text<'_, '_, OK> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl<'a, 'd, const OK: bool> Deref for Text<'a, 'd, OK> {
    type Target = Bytes<'a, 'd>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Event<B, A> {
    Nil,
    Ok,
    Status(B),
    Integer(i64),
    Bulk(B),
    Array(A),
    Error(B),
    Boolean(bool),
    Double(f64),
    BigNumber(B),
    Verbatim(B),
    Map(A),
    Set(A),
    Attribute(A),
}

impl<B, A> Event<B, A> {
    /// Keeps the variant and scalars; each closure runs at most once.
    pub(crate) fn map<C, D>(
        self,
        bytes: impl FnOnce(B) -> C,
        group: impl FnOnce(A) -> D,
    ) -> Event<C, D> {
        match self {
            Self::Nil => Event::Nil,
            Self::Ok => Event::Ok,
            Self::Status(value) => Event::Status(bytes(value)),
            Self::Integer(value) => Event::Integer(value),
            Self::Bulk(value) => Event::Bulk(bytes(value)),
            Self::Array(value) => Event::Array(group(value)),
            Self::Error(value) => Event::Error(bytes(value)),
            Self::Boolean(value) => Event::Boolean(value),
            Self::Double(value) => Event::Double(value),
            Self::BigNumber(value) => Event::BigNumber(bytes(value)),
            Self::Verbatim(value) => Event::Verbatim(bytes(value)),
            Self::Map(value) => Event::Map(group(value)),
            Self::Set(value) => Event::Set(group(value)),
            Self::Attribute(value) => Event::Attribute(group(value)),
        }
    }
}
