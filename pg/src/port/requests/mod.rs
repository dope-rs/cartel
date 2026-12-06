pub mod cancel;
mod sealed;

pub(crate) use sealed::storage::Storage;

use crate::error;
use cartel_core::frame;
use dope::{
    manifold::network::conn::egress::{NonEmpty, metadata},
    net::link::egress::{self, data},
};
use o3::{
    base::cell::region,
    buffer::{Residency, pool},
    depot::queue::pool::fair,
    mem,
};
use std::mem::{align_of, size_of};

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Boundary {
    Close,
    Required,
    Begin,
    Commit,
    Group,
    Open,
    External,
}

const _: () = {
    assert!(size_of::<Boundary>() == size_of::<bool>());
    assert!(align_of::<Boundary>() == align_of::<bool>());
};

pub(crate) fn try_insert<'d>(
    sink: &metadata::Queue<'_, 'd, Frame<'d>>,
    token: &mut region::Token<region::Identity<'d>>,
    frame: NonEmpty<Frame<'d>>,
) -> Result<(), error::Error> {
    sink.try_insert(token, frame).map_err(|rejected| {
        error::Error::RequestEgress(egress::Rejection::Capacity {
            charge: rejected.load.charge(),
            cause: rejected.cause,
        })
    })
}

#[derive(Clone)]
pub(super) struct Plan {
    pub(super) frames: pool::Layout,
    pub(super) controls: pool::Layout,
    pub(super) queue: fair::Plan,
}

pub(crate) enum Body<'d> {
    Owned(frame::Buffer),
    Borrowed(&'d [u8]),
}

#[repr(transparent)]
#[doc(hidden)]
pub struct Frame<'d>(Body<'d>);

impl<'d> Body<'d> {
    pub(crate) fn try_complete(self) -> Result<NonEmpty<Frame<'d>>, error::Error> {
        NonEmpty::try_new(Frame(self)).map_err(Into::into)
    }
}

impl AsRef<[u8]> for Frame<'_> {
    fn as_ref(&self) -> &[u8] {
        match &self.0 {
            Body::Owned(frame) => frame.as_ref(),
            Body::Borrowed(bytes) => bytes,
        }
    }
}

impl Residency for Frame<'_> {
    fn resident(&self) -> usize {
        match &self.0 {
            Body::Owned(frame) => frame.resident(),
            Body::Borrowed(_) => 0,
        }
    }
}

const _: () = {
    assert!(size_of::<Frame<'static>>() == size_of::<frame::Buffer>());
    assert!(align_of::<Frame<'static>>() == align_of::<frame::Buffer>());
    assert!(
        size_of::<NonEmpty<Frame<'static>>>()
            == size_of::<Frame<'static>>() + size_of::<egress::Geometry>()
    );
    assert!(size_of::<Option<NonEmpty<Frame<'static>>>>() == size_of::<NonEmpty<Frame<'static>>>());
};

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
