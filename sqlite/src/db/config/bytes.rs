use o3::proof::width;
use std::num;

/// a number of bytes that SQLite can count
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Bytes(pub(super) i64);

impl TryFrom<u64> for Bytes {
    type Error = num::TryFromIntError;

    fn try_from(n: u64) -> Result<Self, Self::Error> {
        i64::try_from(n).map(Self)
    }
}

impl Bytes {
    pub const fn fixed<const N: u64>() -> Self {
        Self(<i64 as width::Given<N>>::GIVEN)
    }
}
