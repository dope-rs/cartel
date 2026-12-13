use crate::port::{
    Disposition, LaneKey,
    ready::targets::{Sequence, Transaction},
    replies,
    sessions::peers::{Bound, Kind, Lifecycle, Permit, Ready, Sync, Window},
};
use dope::{
    core::driver::{route::KeyTag, schedule::ready::Target},
    manifold::client::{close, conn},
};
use dope_fiber::task::wait;
use o3::buffer::write;
use std::{cell::Cell, marker::PhantomData};

pub(crate) struct Slot<'d, const ID: u8> {
    pub(in crate::port) lane: LaneKey<'d, ID>,
    pub(in crate::port) waiter: wait::Slot<'d>,
    pub(in crate::port) phase: Cell<Option<(Bound<'d, ID>, Lifecycle)>>,
    pub(in crate::port) sequence: Cell<Sequence>,
    pub(in crate::port) key: write::raw::Secret<8, 4>,
}

impl<'d, const ID: u8> Slot<'d, ID> {
    pub(in crate::port) fn new(lane: LaneKey<'d, ID>) -> Self {
        Self {
            lane,
            waiter: wait::Slot::new(),
            phase: Cell::new(None),
            sequence: Cell::new(Sequence::INITIAL),
            key: write::raw::Secret::default(),
        }
    }

    pub(in crate::port) fn set_access(&self, access: Kind, recv: bool) {
        let (bound, phase) = self.live();
        let window = match phase {
            Lifecycle::Ready { window, .. } => window,
            Lifecycle::Handshaking => Window {
                batch: replies::Batch::INITIAL,
                pending: 0,
                sync: Sync::Synced,
            },
            Lifecycle::Closing { .. } => unreachable!("closing"),
        };
        self.phase.set(Some((
            bound,
            Lifecycle::Ready {
                access,
                receiving: recv,
                window,
            },
        )));
    }

    pub(in crate::port) fn retire(&self) {
        self.phase.set(None);
    }

    pub(crate) fn try_bind(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
        ready: Target<'d>,
    ) -> Result<(), close::Reason> {
        if self.phase.get().is_some() {
            return Err(crate::error::resource());
        }
        self.phase
            .set(Some((Bound { token, ready }, Lifecycle::Handshaking)));
        Ok(())
    }

    pub(in crate::port) fn current(
        &self,
        token: conn::Id<'d, KeyTag<ID>>,
    ) -> Option<(Bound<'d, ID>, Lifecycle)> {
        let (bound, phase) = self.phase.get()?;
        (bound.token == token).then_some((bound, phase))
    }

    pub(in crate::port::sessions::peers) fn live(&self) -> (Bound<'d, ID>, Lifecycle) {
        let Some(live) = self.phase.get() else {
            unreachable!("vacant")
        };
        live
    }

    pub(in crate::port) fn is_settled(&self) -> bool {
        self.barriers() == 0
    }

    pub(in crate::port) fn window(&self) -> (conn::Id<'d, KeyTag<ID>>, Window) {
        let (bound, Lifecycle::Ready { window, .. }) = self.live() else {
            unreachable!("window")
        };
        (bound.token, window)
    }

    pub(crate) fn barriers(&self) -> usize {
        let (_, window) = self.window();
        window.pending as usize + usize::from(matches!(window.sync, Sync::Automatic(_)))
    }

    pub(in crate::port) fn settle(&self) -> Option<(Bound<'d, ID>, Lifecycle)> {
        let mut current = self.phase.get()?;
        if let Lifecycle::Ready { window, .. } = &mut current.1 {
            window.pending = window.pending.checked_sub(1)?;
            self.phase.set(Some(current));
        }
        Some(current)
    }

    pub(in crate::port) fn auto_sync(&self) -> Option<Permit<'_, 'd, ID>> {
        let (_, Lifecycle::Ready { window, .. }) = self.phase.get()? else {
            return None;
        };
        matches!(window.sync, Sync::Automatic(_)).then_some(Permit {
            current: window.batch,
            change: Some(Sync::Synced),
            ready: Ready {
                slot: self,
                proof: PhantomData,
            },
        })
    }

    pub(in crate::port) fn active(&self) -> Option<(Bound<'d, ID>, Kind, bool)> {
        let (
            bound,
            Lifecycle::Ready {
                access,
                receiving: recv,
                ..
            },
        ) = self.phase.get()?
        else {
            return None;
        };
        Some((bound, access, recv))
    }

    pub(crate) fn access(&self, token: conn::Id<'d, KeyTag<ID>>) -> Option<(Kind, bool)> {
        let (bound, access, recv) = self.active()?;
        (bound.token == token).then_some((access, recv))
    }

    pub(in crate::port) fn owner<const FINAL: bool>(
        &self,
        target: &Transaction<'d, ID>,
    ) -> Option<(Bound<'d, ID>, Kind, bool)> {
        let active @ (bound, access, _) = self.active()?;
        (bound.token == target.conn
            && matches!(
                (FINAL, access),
                (true, Kind::Finalizing) | (false, Kind::Reserved | Kind::Held)
            )
            && self.sequence.get().0 == target.generation.0.get())
        .then_some(active)
    }

    pub(in crate::port) fn held(&self, tx: Transaction<'d, ID>) -> Option<bool> {
        let (Kind::Held, recv) = self.access(tx.conn)? else {
            return None;
        };
        (self.sequence.get().0 == tx.generation.0.get()).then_some(recv)
    }

    pub(in crate::port) fn start_close(&self, cause: &crate::Error, fate: Disposition) {
        let (bound, _) = self.live();
        self.key.clear();
        self.phase.set(Some((
            bound,
            Lifecycle::Closing {
                disposition: fate,
                cause: *cause,
            },
        )));
    }
}
