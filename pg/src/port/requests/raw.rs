use cartel_core::frame;
use dope::net::link::egress::data;
use o3::{buffer::pool, mem};

use crate::port::requests::{Body, Frame};

// SAFETY: each variant fixes a contiguous slice and its exact retained charge while borrowed.
unsafe impl<'d> data::raw::Contiguous<'d> for Frame<'d> {}

// SAFETY: the same span, visible range and resident capacity are retained.
// Plain adds no clearing action; this is the first mixed-queue representation.
unsafe impl<'d> mem::raw::Convert<Frame<'d>> for pool::Span {
    fn into(self) -> Frame<'d> {
        Frame(Body::Owned(frame::Buffer::new(
            self,
            frame::Sensitivity::Plain,
        )))
    }
}

// SAFETY: the same immutable range and lifetime are retained, with no resident allocation.
unsafe impl<'d, 'source: 'd> mem::raw::Convert<Frame<'d>> for &'source [u8] {
    fn into(self) -> Frame<'d> {
        Frame(Body::Borrowed(self))
    }
}
