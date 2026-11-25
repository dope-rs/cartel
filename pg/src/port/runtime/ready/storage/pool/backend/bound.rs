use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::depot::{index::Initialized, raw::Proof};

use crate::{
    api::tx::control::error::Inactive,
    port,
    port::{
        Storage,
        pool::{backend::Rejected, slot},
    },
};

#[derive(Clone, Copy)]
pub(crate) struct Bound<'a, 'd, const ID: u8> {
    pub(super) slot: &'a slot::Slot<'d, ID>,
    pub(super) target: conn::Id<'d, KeyTag<ID>>,
}

impl<'a, 'd, const ID: u8> Bound<'a, 'd, ID> {
    pub(crate) fn target(self) -> conn::Id<'d, KeyTag<ID>> {
        self.target
    }

    pub(crate) fn try_current(
        self,
        pool: &Storage,
    ) -> Result<port::Backend<'d, ID>, Rejected<'a, 'd, ID>> {
        let bound = match self.slot.snapshot() {
            Some((bound, slot::Lifecycle::Ready { .. })) => bound,
            None => {
                return Err(Rejected::Inactive {
                    owner: self,
                    observed: Inactive::Vacant,
                });
            }
            Some((bound, slot::Lifecycle::Handshaking)) => {
                return Err(Rejected::Inactive {
                    owner: self,
                    observed: Inactive::Handshaking(bound.token),
                });
            }
            Some((
                bound,
                slot::Lifecycle::Closing { disposition: fate },
            )) => {
                // SAFETY: the same synchronous snapshot proves this failure initialized.
                let failure = slot::Slot::failure(unsafe { Proof::new(self.slot) });
                return Err(Rejected::Inactive {
                    owner: self,
                    observed: Inactive::Closing {
                        target: bound.token,
                        cause: failure,
                        disposition: fate,
                    },
                });
            }
        };
        if bound.token != self.target {
            return Err(Rejected::Epoch {
                owner: self,
                observed: bound.token,
            });
        }
        // SAFETY: Bound required a key. Only closing removes it, and the ready
        // epoch still matches. Packet admission cannot reenter or retain the borrow.
        let live = unsafe { Proof::<_, Initialized<super::Key>>::new((&*self.slot.key.get(), ())) };
        pool.acquire(self.target, &live.into().0)
            .ok_or_else(|| Rejected::Capacity {
                owner: self,
                slots: pool.capacity(),
            })
    }
}

const _: () = {
    assert!(
        std::mem::size_of::<Bound<'static, 'static, 0>>()
            == std::mem::size_of::<(&(), conn::Id<'static, KeyTag<0>>)>()
    );
};
