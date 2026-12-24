use crate::{types::clock, value};
use cartel_core::sql;
use o3::{data::bytes::text, store::vector};
use std::fmt;

/// days since 2000-01-01, `i32::MIN` and `i32::MAX` are -infinity and infinity
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date(pub i32);

impl sql::Input for Date {
    type Base = Self;
    type Null = sql::Required;
}

impl value::Fixed for Date {
    const KIND: value::Oid = value::Oid::DATE;
    type Bytes = [u8; 4];
    fn load(bytes: [u8; 4]) -> Result<Self, value::Cause> {
        Ok(Self(i32::from_be_bytes(bytes)))
    }
    fn save(self) -> [u8; 4] {
        self.0.to_be_bytes()
    }
}

impl std::str::FromStr for Date {
    type Err = value::Invalid;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        use crate::types::clock::civil;
        match text {
            "infinity" => Ok(Self(i32::MAX)),
            "-infinity" => Ok(Self(i32::MIN)),
            _ => match civil(text.as_bytes()) {
                Some((day, [])) if (clock::FIRST..clock::LIMIT).contains(&day) => Ok(Self(day)),
                _ => Err(value::Invalid("date")),
            },
        }
    }
}

impl Date {
    fn text(self, out: &mut [clock::Letter; 13]) -> &str {
        use crate::types::clock::render;
        match self.0 {
            i32::MIN => "-infinity",
            i32::MAX => "infinity",
            day @ clock::FIRST..clock::LIMIT => render(out, day, None, &[]),
            _ => "invalid",
        }
    }
}

impl From<&Date> for text::Str<vector::Borne<u8, u8, 13, vector::Copied>> {
    fn from(value: &Date) -> Self {
        Self::prefix(value.text(&mut [clock::DASH; 13]))
    }
}

impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text(&mut [clock::DASH; 13]))
    }
}
