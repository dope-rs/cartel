use crate::protocol::{self, frame, messages::Be};
use cartel_core::memory;
use o3::buffer;

use crate::port::config;
use codec::staging::{Buffered, Policy};
use dope::manifold::client::session::codec;
use std::num;

pub struct Codec {
    pub(in crate::protocol) max_frame_bytes: u32,
}

impl Codec {
    pub fn new<P: crate::port::ready::Policy>(config: &config::Configuration<P>) -> Self {
        Self {
            max_frame_bytes: config.frame_limit(),
        }
    }

    #[inline]
    pub fn required(max_frame_bytes: u32, bytes: &[u8]) -> Result<u32, (protocol::Reason, usize)> {
        let Some(header) = bytes.first_chunk::<5>() else {
            return Ok(5);
        };
        let declared = frame::declared(header);
        if declared < 4 {
            return Err((
                protocol::Reason::FrameLength {
                    declared,
                    minimum: 4,
                },
                bytes.len(),
            ));
        }
        if declared >= max_frame_bytes {
            return Err((
                protocol::Reason::FrameCapacity {
                    declared,
                    capacity: protocol::Length::from_u32(max_frame_bytes),
                },
                5,
            ));
        }
        Ok(declared + 1)
    }

    /// Extends one admitted row; returns remaining bytes and the total row count.
    #[inline]
    pub fn following_rows(
        max_frame_bytes: u32,
        input: protocol::Wire<'_>,
    ) -> (usize, num::NonZero<u32>) {
        let mut tail = input.as_slice();
        let mut rows = num::NonZero::<u32>::MIN;
        while let Some([Be::DATA_ROW, ..]) = tail.first_chunk::<5>() {
            let Ok(len) = Self::required(max_frame_bytes, tail) else {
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
        memory::try_staging(self.max_frame_bytes as usize)
    }

    fn state<'d>(&self, _: buffer::resident::Budget<'d>) {}

    fn storage<'d, S>(&self, source: S, _: &()) -> S {
        source
    }

    fn source<S: buffer::raw::Source>(storage: &S) -> &S {
        storage
    }

    fn edit<S>(storage: &mut S) -> codec::storage::Edit<'_, S> {
        codec::storage::Edit::new(storage)
    }
}
