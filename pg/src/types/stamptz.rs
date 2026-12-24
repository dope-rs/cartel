use crate::{types::clock, value};
use cartel_core::sql;
use o3::{data::bytes::text, store::vector};
use std::{fmt, time};

const ZONED: value::Invalid = value::Invalid("timestamptz");

/// microseconds since 2000-01-01 00:00 in UTC, `i64::MIN` and `i64::MAX` are -infinity and infinity
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamptz(pub i64);

impl sql::Input for Timestamptz {
    type Base = Self;
    type Null = sql::Required;
}

impl value::Fixed for Timestamptz {
    const KIND: value::Oid = value::Oid::ZONED;
    type Bytes = [u8; 8];
    fn load(bytes: [u8; 8]) -> Result<Self, value::Cause> {
        Ok(Self(i64::from_be_bytes(bytes)))
    }
    fn save(self) -> [u8; 8] {
        self.0.to_be_bytes()
    }
}

impl std::str::FromStr for Timestamptz {
    type Err = value::Invalid;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        use crate::types::clock::parse;
        parse::<true>(text).map(Self).ok_or(ZONED)
    }
}

impl TryFrom<time::SystemTime> for Timestamptz {
    type Error = value::Invalid;
    fn try_from(value: time::SystemTime) -> Result<Self, Self::Error> {
        let unix = match value.duration_since(time::UNIX_EPOCH) {
            Ok(span) => span.as_micros() as i128,
            Err(error) => -(error.duration().as_nanos().div_ceil(1000) as i128),
        };
        let us = unix - i128::from(clock::SHIFT);
        if (i128::from(clock::START)..i128::from(clock::END)).contains(&us) {
            Ok(Self(us as i64))
        } else {
            Err(ZONED)
        }
    }
}

impl TryFrom<Timestamptz> for time::SystemTime {
    type Error = value::Invalid;
    fn try_from(value: Timestamptz) -> Result<Self, Self::Error> {
        use std::time::Duration;
        if !(clock::START..clock::END).contains(&value.0) {
            return Err(ZONED);
        }
        let unix = i128::from(value.0) + i128::from(clock::SHIFT);
        let span = Duration::from_micros(unix.unsigned_abs() as u64);
        if unix < 0 {
            time::UNIX_EPOCH.checked_sub(span)
        } else {
            time::UNIX_EPOCH.checked_add(span)
        }
        .ok_or(ZONED)
    }
}

impl Timestamptz {
    fn text(self, out: &mut [clock::Letter; 35]) -> &str {
        use crate::types::clock::{UTC, instant};
        instant(out, self.0, UTC)
    }
}

impl From<&Timestamptz> for text::Str<vector::Borne<u8, u8, 35, vector::Copied>> {
    fn from(value: &Timestamptz) -> Self {
        Self::prefix(value.text(&mut [clock::DASH; 35]))
    }
}

impl fmt::Display for Timestamptz {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text(&mut [clock::DASH; 35]))
    }
}
