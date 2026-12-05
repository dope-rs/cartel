use o3::buffer::{self, bytes::bounded};

use crate::protocol::Wire;

mod codec;
pub(crate) mod raw;
pub use codec::Codec;

pub(crate) fn declared(header: &[u8; 5]) -> u32 {
    u32::from_be_bytes([header[1], header[2], header[3], header[4]])
}

/// The original retained range, selected with endpoints already bounded by u32.
#[repr(transparent)]
pub struct Payload<'input, S: ?Sized>(pub(super) buffer::View<'input, S>);

impl<'input, S: ?Sized> Payload<'input, S> {
    pub fn as_slice(&self) -> &'input [u8] {
        self.0.as_slice()
    }

    pub(crate) fn wire(&self) -> Wire<'input> {
        // SAFETY: the codec admitted this exact immutable range with u32 endpoints.
        Wire::from_raw(unsafe { bounded::raw::Input::new(self.0.as_slice()) })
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
