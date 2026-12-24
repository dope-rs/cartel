use crate::value;
use cartel_core::sql;
use o3::{data::bytes::text, store::vector};
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Uuid(pub [u8; 16]);

impl sql::Input for Uuid {
    type Base = Self;
    type Null = sql::Required;
}

impl value::Fixed for Uuid {
    const KIND: value::Oid = value::Oid::UUID;
    type Bytes = [u8; 16];
    fn load(bytes: [u8; 16]) -> Result<Self, value::Cause> {
        Ok(Self(bytes))
    }
    fn save(self) -> [u8; 16] {
        self.0
    }
}

const PAIRS: [usize; 16] = [0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34];

impl From<&Uuid> for text::Str<vector::Borne<u8, u8, 36, vector::Copied>> {
    fn from(id: &Uuid) -> Self {
        use crate::types::clock::{DASH, Letter};
        let mut out = [DASH; 36];
        for (&at, &byte) in PAIRS.iter().zip(&id.0) {
            [out[at], out[at + 1]] = text::Str::hex(byte);
        }
        Self::prefix(Letter::join(&out))
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(text::Str::from(self).as_ref())
    }
}

impl std::str::FromStr for Uuid {
    type Err = value::Invalid;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        const BAD: value::Invalid = value::Invalid("uuid");
        let input = text.as_bytes();
        let offsets = match input.len() {
            32 => &[0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30],
            36 if [input[8], input[13], input[18], input[23]] == [b'-'; 4] => &PAIRS,
            _ => return Err(BAD),
        };
        let mut bytes = [0; 16];
        for (byte, &at) in bytes.iter_mut().zip(offsets) {
            use o3::data::bytes::scan::Hex;
            *byte = Hex::pair([input[at], input[at + 1]]).or(Err(BAD))?;
        }
        Ok(Self(bytes))
    }
}
