use o3::buffer::{self, write};

pub(super) fn append<'a>(
    out: &mut write::raw::Spare<'_>,
    slices: impl buffer::raw::IteratorExt<'a>,
    len: usize,
) {
    // SAFETY: the admitted Bind covers these writes in the original slot.
    // Only the copied bytes in its disjoint suffix advance the count.
    unsafe {
        let (used, tail) = out.spare_parts();
        slices.copy_to(tail.as_mut_ptr().cast());
        *used += len as u32;
    }
}

pub(super) fn header<'a>(out: &'a mut write::raw::Spare<'_>) -> write::raw::Header<'a, 4> {
    // SAFETY: the admitted Bind includes the length word in the same slot.
    unsafe { write::raw::Header::new(out) }
}
