use crate::protocol::frame::Codec;
use crate::{port::config::FRAME_HEADER_BYTES, protocol::Wire};
use dope::core::io::transfer::MAX_BYTES;
use o3::buffer::{self, bytes::bounded, write::consume::scope::Prefix};
use std::num::NonZero;

type Input<'a, S> = buffer::raw::Input<&'a mut S, Prefix<{ MAX_BYTES as u32 }>>;

/// # Safety
/// The unchanged source contains the complete frame. Its byte count, including
/// the header, is in `FRAME_HEADER_BYTES..=MAX_BYTES`.
pub(in crate::protocol) unsafe fn complete<S: buffer::raw::Source>(
    source: &mut S,
    count: usize,
) -> (u8, Input<'_, S>) {
    unsafe {
        let tag = *source.as_ref().get_unchecked(0);
        let input = buffer::raw::Input::from(source)
            .prefix(FRAME_HEADER_BYTES, NonZero::new_unchecked(count));
        (tag, input)
    }
}

pub(in crate::protocol) fn collected<S: buffer::raw::Source>(
    first: Input<'_, S>,
    limit: u32,
    data_row: bool,
) -> (Input<'_, S>, NonZero<u32>) {
    let (source, prefix) = first.into_parts();
    let count = prefix.count().get() as usize;
    let (end, rows) = if data_row {
        let bytes = source.as_ref();
        let bytes = bytes.get(..MAX_BYTES).unwrap_or(bytes);
        // SAFETY: the original prefix is bounded by both this source and MAX_BYTES.
        let tail =
            unsafe { Wire::from_raw(bounded::raw::Input::new(bytes.get_unchecked(count..))) };
        let (left, rows) = Codec::rows(limit, tail);
        (bytes.len() - left, rows)
    } else {
        (count, NonZero::<u32>::MIN)
    };
    // SAFETY: the positive first count only grew by complete frames in that bounded slice.
    (
        unsafe { buffer::raw::Input::from(source).prefix(0, NonZero::new_unchecked(end)) },
        rows,
    )
}
