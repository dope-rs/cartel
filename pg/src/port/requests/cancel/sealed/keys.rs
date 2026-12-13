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
use o3::depot::capacity;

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

impl<'a, 'd, const ID: u8> Bound<'a, 'd, ID> {
    pub(crate) fn target(self) -> conn::Id<'d, KeyTag<ID>> {
        self.target
    }

    pub(crate) fn try_current(self, pool: &Storage) -> Result<Payload, Rejected<'a, 'd, ID>> {
        let observed = match self.slot.phase.get() {
            None => Inactive::Vacant,
            Some((bound, Lifecycle::Handshaking)) => Inactive::Handshaking(bound.token),
            Some((
                bound,
                Lifecycle::Closing {
                    disposition: fate,
                    cause,
                },
            )) => Inactive::Closing {
                target: bound.token,
                cause,
                disposition: fate,
            },
            Some((bound, Lifecycle::Ready { .. })) => {
                if bound.token != self.target {
                    return Err(Rejected::Epoch {
                        owner: self,
                        observed: bound.token,
                    });
                }
                return match pool.acquire(&self.slot.key) {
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

    pub(crate) fn try_install<P: ready::Policy>(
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
        slot.key
            .try_install(bytes)
            .map_err(|capacity::Full| protocol::Reason::DuplicateBackendKey)
    }

    pub(crate) fn lookup<P: ready::Policy>(
        core: &'a Shared<'d, ID, P>,
        target: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<(Self, i32)> {
        let slot = core.slot(target.lane())?;
        slot.access(target)?;
        let pid = i32::from_be_bytes(slot.key.prefix()?);
        Some((Self { slot, target }, pid))
    }
}
