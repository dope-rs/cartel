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
