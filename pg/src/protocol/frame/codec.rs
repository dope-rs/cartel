use crate::protocol::{self, frame, messages::Be};
use cartel_core::memory;
use o3::buffer::{self, resident};

use crate::port::{config, ready};
use codec::staging::{Buffered, Policy};
use dope::manifold::client::session::codec::{self, storage};
use std::num;

pub struct Codec {
    pub(in crate::protocol) max_frame_bytes: u32,
}

impl Codec {
    pub fn new<P: ready::Policy>(config: &config::Config<P>) -> Self {
        Self {
            max_frame_bytes: config.frame_limit(),
        }
    }

    pub fn required(limit: u32, bytes: &[u8]) -> Result<u32, (protocol::Reason, usize)> {
        let Some(header) = bytes.first_chunk::<5>() else {
            return Ok(5);
        };
        Self::length(limit, header, bytes.len())
    }

    fn length(
        limit: u32,
        header: &[u8; 5],
        available: usize,
    ) -> Result<u32, (protocol::Reason, usize)> {
        let declared = frame::declared(header);
        if declared < 4 {
            return Err((
                protocol::Reason::FrameLength {
                    declared,
                    minimum: 4,
                },
                available,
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
        Ok(declared + 1)
    }

    /// Extends one admitted row; returns remaining bytes and the total row count.
    pub fn rows(limit: u32, input: protocol::Wire<'_>) -> (usize, num::NonZero<u32>) {
        let mut tail = input.as_slice();
        let mut rows = num::NonZero::<u32>::MIN;
        while let Some(header @ [Be::DATA_ROW, ..]) = tail.first_chunk::<5>() {
            let Ok(len) = Self::length(limit, header, tail.len()) else {
                break;
            };
            let Some(next) = tail.get(len as usize..) else {
                break;
            };
            // SAFETY: one initial row plus at most u32::MAX / 5 following rows fits.
            rows = unsafe { num::NonZero::new_unchecked(rows.get() + 1) };
            tail = next;
        }
        (tail.len(), rows)
    }
}

impl codec::Codec for Codec {
    type Staging = Buffered;
    type State<'d> = ();
    type Storage<S> = S;

    fn staging(&self) -> <Self::Staging as Policy>::Spec {
        memory::Ingress::try_staging(self.max_frame_bytes as usize)
    }

    fn input<'d, S>(&self, source: S, _: resident::Budget<'d>) -> (S, ()) {
        (source, ())
    }

    fn source<S: buffer::raw::Source>(storage: &S) -> &S {
        storage
    }

    fn edit<S>(storage: &mut S) -> storage::Edit<'_, S> {
        storage::Edit::new(storage)
    }
}
