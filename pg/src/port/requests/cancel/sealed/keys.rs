use crate::{
    api::tx::control::error::Inactive,
    port::{
        ready,
        requests::cancel::{Payload, Rejected, Storage},
        sessions::{
            Shared,
            peers::{Lifecycle, Slot},
        },
    },
    protocol,
};
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::depot;
use zeroize::Zeroize;

#[derive(Clone, Copy)]
pub(crate) struct Bound<'a, 'd, const ID: u8> {
    slot: &'a Slot<'d, ID>,
    target: conn::Id<'d, KeyTag<ID>>,
}

const _: () = {
    assert!(
        std::mem::size_of::<Bound<'static, 'static, 0>>()
            == std::mem::size_of::<(&(), conn::Id<'static, KeyTag<0>>)>()
    );
};

pub(crate) struct Key([u8; 8]);

impl Drop for Key {
    fn drop(&mut self) {
        self.0[4..].zeroize();
    }
}

impl<'a, 'd, const ID: u8> Bound<'a, 'd, ID> {
    pub(crate) fn target(self) -> conn::Id<'d, KeyTag<ID>> {
        self.target
    }

    pub(crate) fn try_current(self, pool: &Storage) -> Result<Payload, Rejected<'a, 'd, ID>> {
        let observed = match self.slot.snapshot() {
            None => Inactive::Vacant,
            Some((bound, Lifecycle::Handshaking)) => Inactive::Handshaking(bound.token),
            Some((bound, Lifecycle::Closing { disposition: fate })) => Inactive::Closing {
                target: bound.token,
                // SAFETY: the same synchronous snapshot proves this failure initialized.
                cause: Slot::failure(unsafe { depot::raw::Proof::new(self.slot) }),
                disposition: fate,
            },
            Some((bound, Lifecycle::Ready { .. })) => {
                if bound.token != self.target {
                    return Err(Rejected::Epoch {
                        owner: self,
                        observed: bound.token,
                    });
                }
                // SAFETY: cancel admitted this key. Only closing removes it, and the ready
                // epoch still matches. Packet admission cannot reenter or retain this borrow.
                let key = unsafe { (&*self.slot.key.get()).project() };
                return match pool.acquire(&key.0) {
                    Some(payload) => Ok(payload),
                    None => Err(Rejected::Capacity {
                        owner: self,
                        slots: pool.slots,
                    }),
                };
            }
        };
        Err(Rejected::Inactive {
            owner: self,
            observed,
        })
    }
}

impl Key {
    pub(crate) fn try_install<'d, const ID: u8, P: ready::Policy>(
        core: &Shared<'d, ID, P>,
        token: conn::Id<'d, KeyTag<ID>>,
        data: protocol::Wire<'_>,
    ) -> Result<(), protocol::Reason> {
        let Ok(bytes) = <&[u8; 8]>::try_from(data.as_slice()) else {
            return Err(protocol::Reason::BackendKeyWidth {
                actual: data.length(),
            });
        };
        let Some((slot, Lifecycle::Handshaking)) = core.connection(token) else {
            return Err(protocol::Reason::BackendKeyStale);
        };
        // SAFETY: key access is synchronous on this worker and no borrow escapes.
        unsafe { &mut *slot.key.get() }
            .vacant()
            .ok_or(protocol::Reason::DuplicateBackendKey)?
            .insert(Key(*bytes));
        Ok(())
    }

    pub(crate) fn cancel<'a, 'd, const ID: u8, P: ready::Policy>(
        core: &'a Shared<'d, ID, P>,
        target: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<(Bound<'a, 'd, ID>, i32)> {
        let slot = core.slot(target.lane())?;
        slot.access(target)?;
        // SAFETY: only the copied PID leaves this synchronous lookup.
        let key = unsafe { &*slot.key.get() }.get()?;
        let [a, b, c, d, ..] = key.0;
        Some((Bound { slot, target }, i32::from_be_bytes([a, b, c, d])))
    }
}
