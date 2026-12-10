use std::str::{self, Utf8Error};

const HIGH: u128 = u128::from_ne_bytes([0x80; 16]);

pub(super) fn text(bytes: &[u8]) -> Result<&str, Utf8Error> {
    let mut rest = bytes;
    let rest = loop {
        match rest.split_first_chunk::<16>() {
            Some((chunk, tail)) => match u128::from_le_bytes(*chunk) & HIGH {
                0 => rest = tail,
                high => {
                    break rest
                        .get(high.trailing_zeros() as usize / 8..)
                        .unwrap_or(rest);
                }
            },
            None if bytes
                .last_chunk::<16>()
                .is_some_and(|last| u128::from_ne_bytes(*last) & HIGH == 0) =>
            {
                break &[];
            }
            None => break rest,
        }
    };
    if rest.is_empty() || str::from_utf8(rest).is_ok() {
        return Ok(unsafe { str::from_utf8_unchecked(bytes) });
    }
    str::from_utf8(bytes)
}
