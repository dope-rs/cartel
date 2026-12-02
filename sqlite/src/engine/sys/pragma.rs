use o3::buffer::write::{self, Sink as _};
use std::{mem::MaybeUninit, str};

pub(super) fn sql<'a>(
    buffer: &'a mut [MaybeUninit<u8>; 96],
    name: &str,
    value: i64,
) -> Result<super::Sql<'a>, crate::Error> {
    let capacity = buffer.len();
    let mut output = write::raw::Slice::uninit(buffer);
    let failure = |error: write::consume::Error| {
        let (added, available) = error.into_parts();
        crate::Error::PragmaBytes {
            start: capacity - available,
            added: added.get(),
        }
    };
    output
        .write_slices([b"PRAGMA ", name.as_bytes(), b"="])
        .map_err(failure)?;
    if value.is_negative() {
        output.write_byte(b'-').map_err(failure)?;
    }
    let mut digits = [0; 20];
    let digits = cartel_core::raw::write_digits(&mut digits, value.unsigned_abs());
    output.write_slice(digits).map_err(failure)?;
    // SAFETY: the initialized prefix contains the UTF-8 name and ASCII syntax and digits.
    super::Sql::new(unsafe { str::from_utf8_unchecked(output.into_mut()) })
}
