use crate::{
    port::{config, ready},
    protocol::{self, messages::Be},
};
use cartel_core::memory;
use dope::manifold::client::session::codec::{
    self,
    staging::{Buffered, Policy},
};
use o3::buffer::{
    self, resident,
    write::consume::{Replay, scope::Prefix},
};
use std::num;

pub struct Codec {
    pub(super) max_frame_bytes: u32,
}

impl Codec {
    pub fn new<P: ready::Policy, M>(config: &config::Config<P, M>) -> Self {
        Self {
            max_frame_bytes: config.frame_limit(),
        }
    }

    pub fn required(limit: u32, bytes: &[u8]) -> Result<u32, (protocol::Reason, usize)> {
        let Some(header) = bytes.first_chunk::<5>() else {
            return Ok(5);
        };
        Self::length(limit, header, bytes.len()).map(num::NonZero::get)
    }

    pub(super) fn length(
        limit: u32,
        header: &[u8; 5],
        buffered: usize,
    ) -> Result<num::NonZero<u32>, (protocol::Reason, usize)> {
        let declared = u32::from_be_bytes([header[1], header[2], header[3], header[4]]);
        if declared < 4 {
            return Err((
                protocol::Reason::FrameLength {
                    declared,
                    minimum: 4,
                },
                buffered,
            ));
        }
        if declared >= limit {
            return Err((
                protocol::Reason::FrameCapacity {
                    declared,
                    capacity: protocol::Length::from_u32(limit),
                },
                5,
            ));
        }
        Ok(num::NonZero::<u32>::MIN.saturating_add(declared))
    }

    pub fn rows<'a, S: buffer::raw::Source, const MAX: u32>(
        limit: u32,
        first: &'a mut buffer::raw::Input<&mut S, Prefix<MAX>>,
    ) -> (Replay<'a, S>, num::NonZero<u32>) {
        Replay::extend_be32(first, Be::DATA_ROW, limit)
    }
}

impl codec::Codec for Codec {
    type Staging = Buffered;
    type State<'d, P: resident::Payer> = ();
    type Storage<S> = S;

    fn staging(&self) -> <Self::Staging as Policy>::Spec {
        memory::Ingress::try_staging(self.max_frame_bytes as usize)
    }

    fn input<'d, S, P: resident::Payer>(&self, source: S, _: resident::Budget<'d, P>) -> (S, ()) {
        (source, ())
    }
}

/// The original retained range, selected with endpoints already bounded by u32.
#[repr(transparent)]
pub struct Payload<'input, S: ?Sized>(pub(super) buffer::View<'input, S>);

impl<'input, S: ?Sized> Payload<'input, S> {
    pub fn as_slice(&self) -> &'input [u8] {
        self.0.as_slice()
    }

    pub(crate) fn into_inner(self) -> buffer::View<'input, S> {
        self.0
    }
}

const _: () = {
    assert!(
        size_of::<Payload<'static, buffer::storage::Shared>>()
            == size_of::<buffer::View<'static, buffer::storage::Shared>>()
    );
};
