pub mod cancel;
mod sealed;

pub(crate) use sealed::storage::Outbound;
pub use sealed::storage::{Buffer, Storage};

use crate::{RequestFrame, error};
use cartel_core::frame;
use dope::{
    manifold::network::conn::egress::{NonEmpty, metadata},
    net::link::egress::{self, data},
};
use o3::{base::cell::region, buffer::pool::Layout, depot::queue::pool};
use std::{
    mem::{align_of, size_of},
    num::NonZero,
};

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Boundary {
    Close,
    Required,
    Begin,
    Commit,
    Group,
    Open,
}

const _: () = {
    assert!(size_of::<Boundary>() == size_of::<bool>());
    assert!(align_of::<Boundary>() == align_of::<bool>());
};

pub(crate) fn try_insert<'d>(
    sink: &metadata::Queue<'_, 'd, RequestFrame<'d>>,
    token: &mut region::Token<region::Identity<'d>>,
    frame: NonEmpty<RequestFrame<'d>>,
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
    pub(super) frames: Layout,
    pub(super) controls: Layout,
    pub(super) queue: pool::Plan<NonZero<u32>>,
}

const _: () = {
    assert!(size_of::<RequestFrame<'static>>() == size_of::<data::Frame<frame::Policy>>());
    assert!(align_of::<RequestFrame<'static>>() == align_of::<data::Frame<frame::Policy>>());
    assert!(
        size_of::<NonEmpty<RequestFrame<'static>>>()
            == size_of::<RequestFrame<'static>>() + size_of::<egress::Geometry>()
    );
    assert!(
        size_of::<Option<NonEmpty<RequestFrame<'static>>>>()
            == size_of::<NonEmpty<RequestFrame<'static>>>()
    );
};
