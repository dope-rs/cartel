use crate::{
    api::tx::control::error::Inactive,
    port::{self, Storage},
};
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::depot::{self, index::Initialized};
use std::num::NonZero;

#[derive(Clone, Copy)]
pub(crate) struct Bound<'a, 'd, const ID: u8> {
    pub(super) slot: &'a port::Slot<'d, ID>,
    pub(super) target: conn::Id<'d, KeyTag<ID>>,
}

impl<'a, 'd, const ID: u8> Bound<'a, 'd, ID> {
    pub(crate) fn target(self) -> conn::Id<'d, KeyTag<ID>> {
        self.target
    }

    pub(crate) fn try_current(self, pool: &Storage) -> Result<port::Payload, Rejected<'a, 'd, ID>> {
        let bound = match self.slot.snapshot() {
            Some((bound, port::Lifecycle::Ready { .. })) => bound,
            None => {
                return Err(Rejected::Inactive {
                    owner: self,
                    observed: Inactive::Vacant,
                });
            }
            Some((bound, port::Lifecycle::Handshaking)) => {
                return Err(Rejected::Inactive {
                    owner: self,
                    observed: Inactive::Handshaking(bound.token),
                });
            }
            Some((bound, port::Lifecycle::Closing { disposition: fate })) => {
                // SAFETY: the same synchronous snapshot proves this failure initialized.
                let failure = port::Slot::failure(unsafe { depot::raw::Proof::new(self.slot) });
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
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<port::Key>>::new((&*self.slot.key.get(), ()))
        };
        pool.acquire(&live.into().0)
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

pub(crate) enum Rejected<'a, 'd, const ID: u8> {
    Capacity {
        owner: Bound<'a, 'd, ID>,
        slots: NonZero<usize>,
    },
    Inactive {
        owner: Bound<'a, 'd, ID>,
        observed: Inactive<'d, ID>,
    },
    Epoch {
        owner: Bound<'a, 'd, ID>,
        observed: conn::Id<'d, KeyTag<ID>>,
    },
}
