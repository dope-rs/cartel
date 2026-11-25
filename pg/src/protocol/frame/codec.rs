use crate::protocol::{self, frame, messages::Be};
use cartel_core::memory;
use o3::buffer;

use crate::port::config;
use codec::staging::{Buffered, Policy};
use dope::manifold::client::session::codec;
use std::num;

use o3::buffer::write::consume::scope;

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
    pub fn required(
        max_frame_bytes: u32,
        bytes: &[u8],
    ) -> Result<u32, (protocol::Reason, usize)> {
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

pub type Item<'id, T> = Result<
    (
        T,
        scope::End<'id, { dope::core::io::transfer::MAX_BYTES as u32 }>,
    ),
    scope::Error,
>;

pub struct Complete<'id, 'input, 'd, R: buffer::Cursor> {
    pub(in crate::protocol) input: codec::Input<'id, 'input, 'd, R>,
    pub(in crate::protocol) len: usize,
    pub(in crate::protocol) typ: u8,
    pub(in crate::protocol) max_frame_bytes: u32,
}

impl<'id, 'input, 'd, R: buffer::Cursor> Complete<'id, 'input, 'd, R> {
    pub const fn tag(&self) -> u8 {
        self.typ
    }

    pub fn try_payload(self) -> Item<'id, frame::Payload<'input, 'd, R>> {
        let (payload, consumed) = self.input.try_prefix(
            config::FRAME_HEADER_BYTES,
            num::NonZero::<usize>::MIN.saturating_add(self.len - 1),
        )?;
        Ok((frame::Payload(payload), consumed))
    }

    pub fn collected(self) -> Item<'id, (frame::Payload<'input, 'd, R>, num::NonZero<u32>)>
    where
        R: buffer::hold::raw::Retain<'d>,
    {
        let (end, rows) = if self.typ == Be::DATA_ROW {
            let input = self.input.as_slice();
            let input = match input.get(..dope::core::io::transfer::MAX_BYTES) {
                Some(prefix) => prefix,
                None => input,
            };
            // SAFETY: Complete retains a fully present first frame admitted within MAX_BYTES.
            let tail = unsafe { input.get_unchecked(self.len..) };
            // SAFETY: this suffix retains the admitted native input extent.
            let tail = protocol::Wire::from_raw(unsafe {
                o3::buffer::bytes::bounded::raw::Input::new(tail)
            });
            let (remaining, rows) = Codec::following_rows(self.max_frame_bytes, tail);
            (input.len() - remaining, rows)
        } else {
            (self.len, num::NonZero::<u32>::MIN)
        };
        let (payload, consumed) = self
            .input
            .try_prefix(0, num::NonZero::<usize>::MIN.saturating_add(end - 1))?;
        Ok(((frame::Payload(payload), rows), consumed))
    }
}

impl codec::Codec for Codec {
    type Head<'input, 'd, R: buffer::Cursor>
        = std::convert::Infallible
    where
        R: 'input,
        'd: 'input;
    type Error = scope::Error;
    type Staging = Buffered;

    fn staging(&self) -> <Self::Staging as Policy>::Spec {
        memory::try_staging(self.max_frame_bytes as usize)
    }
}

impl codec::Stateful for Codec {
    type State<'d> = ();
    type Storage<S> = S;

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

    fn restart<'a, 'd, S>(&self, storage: &'a mut S, _: &()) -> codec::storage::Edit<'a, S> {
        Self::edit(storage)
    }
}

