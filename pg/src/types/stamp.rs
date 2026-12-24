use crate::{types::clock, value};
use cartel_core::sql;
use o3::{data::bytes::text, store::vector};
use std::fmt;

/// microseconds since 2000-01-01 00:00, `i64::MIN` and `i64::MAX` are -infinity and infinity
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(pub i64);

impl sql::Input for Timestamp {
    type Base = Self;
    type Null = sql::Required;
}

impl value::Fixed for Timestamp {
    const KIND: value::Oid = value::Oid::STAMP;
    type Bytes = [u8; 8];
    fn load(bytes: [u8; 8]) -> Result<Self, value::Cause> {
        Ok(Self(i64::from_be_bytes(bytes)))
    }
    fn save(self) -> [u8; 8] {
        self.0.to_be_bytes()
    }
}

impl std::str::FromStr for Timestamp {
    type Err = value::Invalid;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        use crate::types::clock::parse;
        parse::<false>(text)
            .map(Self)
            .ok_or(value::Invalid("timestamp"))
    }
}

impl Timestamp {
    fn text(self, out: &mut [clock::Letter; 29]) -> &str {
        use crate::types::clock::instant;
        instant(out, self.0, &[])
    }
}

impl From<&Timestamp> for text::Str<vector::Borne<u8, u8, 29, vector::Copied>> {
    fn from(value: &Timestamp) -> Self {
        Self::prefix(value.text(&mut [clock::DASH; 29]))
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text(&mut [clock::DASH; 29]))
    }
}
