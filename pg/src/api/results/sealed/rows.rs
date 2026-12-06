use crate::{
    api::results::Storage,
    protocol::{self, frame},
};
use cartel_core::reply::{self, usage};
use o3::buffer::bytes::bounded;

pub(super) struct Frames<'a>(pub(super) &'a [u8]);

impl<'a> Iterator for Frames<'a> {
    type Item = protocol::Wire<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (header, tail) = self.0.split_first_chunk::<5>()?;
        let length = frame::declared(header).wrapping_sub(4);
        // SAFETY: Complete::collected admitted this entire frame in the same immutable
        // run. Its body is within tail and inherits the run's u32 extent.
        let row = unsafe {
            let (body, next) = tail.split_at_unchecked(length as usize);
            self.0 = next;
            bounded::raw::Input::new(body)
        };
        Some(protocol::Wire::from_raw(row))
    }
}

pub(in crate::api::results) struct Rows<'a, 'd> {
    groups: reply::BatchIter<'a, crate::ReplyRow<'d>, usage::Counted>,
    frames: Frames<'a>,
}

impl<'a, 'd> Rows<'a, 'd> {
    pub(in crate::api::results) fn new(batch: &'a Storage<'_, 'd>) -> Self {
        Self {
            groups: batch.iter(),
            frames: Frames(&[]),
        }
    }
}

impl<'a> Iterator for Rows<'a, '_> {
    type Item = protocol::Wire<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(row) = self.frames.next() {
                return Some(row);
            }
            self.frames = Frames(self.groups.next()?.as_slice());
        }
    }
}
