use crate::protocol::{self, frame, messages::Be};
use cartel_core::memory;
use o3::buffer::resident;

use crate::port::{config, ready};
use codec::staging::{Buffered, Policy};
use dope::manifold::client::session::codec;
use std::num;

pub struct Codec {
    pub(in crate::protocol) max_frame_bytes: u32,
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

    pub(in crate::protocol) fn length(
        limit: u32,
        header: &[u8; 5],
        buffered: usize,
    ) -> Result<num::NonZero<u32>, (protocol::Reason, usize)> {
        let declared = frame::declared(header);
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

    /// Extends one admitted row; returns remaining bytes and the total row count.
    pub fn rows(limit: u32, input: protocol::Wire<'_>) -> (usize, num::NonZero<u32>) {
        let mut tail = input.as_slice();
        let mut extra = 0u32;
        while let Some(header @ [Be::DATA_ROW, ..]) = tail.first_chunk::<5>() {
            let Ok(len) = Self::length(limit, header, tail.len()) else {
                break;
            };
            let Some(next) = tail.get(len.get() as usize..) else {
                break;
            };
            extra += 1;
            tail = next;
        }
        (tail.len(), num::NonZero::<u32>::MIN.saturating_add(extra))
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
