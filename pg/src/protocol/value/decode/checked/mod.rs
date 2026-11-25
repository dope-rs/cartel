use crate::{
    protocol::{Wire, value::decode},
    schema::{Project, Row},
};

mod cursor;
mod sealed;
pub use cursor::Cursor;
pub(crate) use sealed::Sealed;

/// The closed field descriptions supported by retained, validated projection.
pub trait Fields: Sealed {}

impl<T: Sealed> Fields for T {}

pub(crate) fn validate<P: Project<Fields: Fields>>(bytes: Wire<'_>) -> Result<(), crate::Error> {
    let mut reader = decode::RowReader::for_row::<P>(bytes)?;
    P::Fields::decode(&mut reader)?;
    reader.finish()
}

/// # Safety
/// The immutable retained owner validated these same bytes as P's fields.
pub(crate) unsafe fn read<P: Project<Fields: Fields>>(bytes: &[u8]) -> P::View<'_> {
    // SAFETY: validation consumed the complete two-byte row header.
    let bytes = unsafe { bytes.get_unchecked(2..) };
    P::project(P::Fields::read(&mut Cursor { bytes }))
}

const _: () = {
    assert!(size_of::<Cursor<'static>>() == size_of::<&[u8]>());
};

impl Sealed for () {
    fn read<'row>(_: &mut Cursor<'row>) {}
}

impl<A: Sealed, B: Sealed> Sealed for (A, B) {
    fn read<'row>(cursor: &mut Cursor<'row>) -> Self::View<'row> {
        (A::read(cursor), B::read(cursor))
    }
}

impl Sealed for bool {
    fn read<'row>(cursor: &mut Cursor<'row>) -> bool {
        // SAFETY: the closed field sequence validated a nonnull byte equal to zero or one.
        let [value] = unsafe { cursor.fixed() };
        value != 0
    }
}

impl Sealed for i32 {
    fn read<'row>(cursor: &mut Cursor<'row>) -> i32 {
        // SAFETY: the closed field sequence validated this nonnull four-byte scalar.
        i32::from_be_bytes(unsafe { cursor.fixed() })
    }
}

impl Sealed for i64 {
    fn read<'row>(cursor: &mut Cursor<'row>) -> i64 {
        // SAFETY: the closed field sequence validated this nonnull eight-byte scalar.
        i64::from_be_bytes(unsafe { cursor.fixed() })
    }
}

impl Sealed for String {
    fn read<'row>(cursor: &mut Cursor<'row>) -> &'row str {
        // SAFETY: validation proved the length prefix, complete nonnull payload and UTF-8.
        unsafe { cursor.text::<0>() }
    }
}

impl Sealed for crate::Jsonb {
    fn read<'row>(cursor: &mut Cursor<'row>) -> &'row str {
        // SAFETY: validation also proved the version byte and UTF-8 after that byte.
        unsafe { cursor.text::<1>() }
    }
}
