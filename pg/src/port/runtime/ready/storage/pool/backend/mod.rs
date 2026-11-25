use dope::{core::driver::route::KeyTag, manifold::client::conn};
use zeroize::Zeroize;

use crate::{port::pool::slot, protocol};

mod bound;
mod rejected;

pub(crate) use bound::Bound;
pub(crate) use rejected::Rejected;

pub(super) struct Key([u8; 8]);

impl Drop for Key {
    #[inline]
    fn drop(&mut self) {
        self.0[4..].zeroize();
    }
}

impl<'d, const ID: u8, P: protocol::runtime::ready::Policy> protocol::runtime::Shared<'d, ID, P> {
    pub(crate) fn try_install_key(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        data: protocol::Wire<'_>,
    ) -> Result<(), protocol::Reason> {
        let Ok(bytes) = <&[u8; 8]>::try_from(data.as_slice()) else {
            return Err(protocol::Reason::BackendKeyWidth {
                actual: data.length(),
            });
        };
        let Some(slot) = self
            .connection(token)
            .filter(|slot| matches!(slot.phase(), Some(slot::Lifecycle::Handshaking)))
        else {
            return Err(protocol::Reason::BackendKeyStale);
        };
        // SAFETY: key access is synchronous on this worker and no borrow escapes.
        unsafe { &mut *slot.key.get() }
            .vacant()
            .ok_or(protocol::Reason::DuplicateBackendKey)?
            .insert(Key(*bytes));
        Ok(())
    }

    pub(crate) fn cancel_key(
        &self,
        target: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<(Bound<'_, 'd, ID>, i32)> {
        let slot = self
            .connection(target)
            .filter(|slot| matches!(slot.phase(), Some(slot::Lifecycle::Ready { .. })))?;
        // SAFETY: only the copied PID leaves this synchronous lookup.
        let key = unsafe { &*slot.key.get() }.get()?;
        let [a, b, c, d, ..] = key.0;
        Some((Bound { slot, target }, i32::from_be_bytes([a, b, c, d])))
    }
}
