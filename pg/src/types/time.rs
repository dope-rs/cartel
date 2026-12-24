use crate::{types::clock, value};
use cartel_core::sql;
use o3::{data::bytes::text, store::vector};
use std::fmt;

/// microseconds since midnight
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Time(pub i64);

impl sql::Input for Time {
    type Base = Self;
    type Null = sql::Required;
}

impl value::Fixed for Time {
    const KIND: value::Oid = value::Oid::TIME;
    type Bytes = [u8; 8];
    fn load(bytes: [u8; 8]) -> Result<Self, value::Cause> {
        Ok(Self(i64::from_be_bytes(bytes)))
    }
    fn save(self) -> [u8; 8] {
        self.0.to_be_bytes()
    }
}

impl std::str::FromStr for Time {
    type Err = value::Invalid;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        use crate::types::clock::time;
        match time(text.as_bytes()) {
            Some((us, [])) => Ok(Self(us)),
            _ => Err(value::Invalid("time")),
        }
    }
}

impl Time {
    fn text(self, out: &mut [clock::Letter; 15]) -> &str {
        use crate::types::clock::{DAY, digits};
        if !(0..=DAY).contains(&self.0) {
            return "invalid";
        }
        let end = digits(self.0, out);
        &clock::Letter::join(out)[..end]
    }
}

impl From<&Time> for text::Str<vector::Borne<u8, u8, 15, vector::Copied>> {
    fn from(value: &Time) -> Self {
        Self::prefix(value.text(&mut [clock::COLON; 15]))
    }
}

impl fmt::Display for Time {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text(&mut [clock::COLON; 15]))
    }
}
