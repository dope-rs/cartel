use crate::{config, retry};
use std::{cell, marker, mem};

/// Retains the exact settings that selected this owner's timer resources.
pub(crate) struct Configured<'d> {
    config: config::Config,
    slot: cell::UnsafeCell<retry::Slot<'d>>,
    work: crate::api::work::Work,
}

/// Exclusive retry authority; the owner's configuration remains independently shared.
pub(crate) struct Loan<'slot, 'd> {
    source: &'slot Configured<'d>,
    unique: marker::PhantomData<&'slot mut retry::Slot<'d>>,
}

impl<'d> Configured<'d> {
    pub(crate) fn new(
        config: config::Config,
        slot: retry::Slot<'d>,
        work: crate::api::work::Work,
    ) -> Self {
        Self {
            config,
            slot: cell::UnsafeCell::new(slot),
            work,
        }
    }
    pub(crate) fn finish(&mut self) {
        self.slot.get_mut().finish();
    }
    pub(crate) fn work(&self) -> &crate::api::work::Work {
        &self.work
    }

    pub(crate) const fn config(&self) -> &config::Config {
        &self.config
    }

    /// # Safety
    /// The caller owns the sole installation grant for this source. No earlier loan or
    /// reference to its retry state may remain live. The source must outlive the loan.
    pub(crate) unsafe fn loan(&self) -> Loan<'_, 'd> {
        Loan {
            source: self,
            unique: marker::PhantomData,
        }
    }
}

impl<'slot, 'd> Loan<'slot, 'd> {
    pub(crate) const fn work(&self) -> &'slot crate::api::work::Work {
        &self.source.work
    }

    pub(crate) const fn config(&self) -> &'slot config::Config {
        &self.source.config
    }

    #[inline(always)]
    pub(crate) fn finish(&mut self) {
        self.slot_mut().finish();
    }

    pub(crate) const fn slot(&self) -> &retry::Slot<'d> {
        // SAFETY: the installation grant excludes other loans; this borrow freezes its loan.
        unsafe { &*self.source.slot.get() }
    }

    pub(super) fn slot_mut(&mut self) -> &mut retry::Slot<'d> {
        // SAFETY: this exclusive loan projects only the mutable retry field, never Config.
        unsafe { &mut *self.source.slot.get() }
    }

    pub(crate) fn reborrow(&mut self) -> Loan<'_, 'd> {
        Loan {
            source: self.source,
            unique: marker::PhantomData,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Loan<'static, 'static>>() == mem::size_of::<usize>());
    assert!(
        mem::size_of::<Configured<'static>>()
            == (mem::size_of::<config::Config>()
                + mem::size_of::<retry::Slot<'static>>()
                + mem::size_of::<crate::api::work::Work>())
            .next_multiple_of(mem::align_of::<Configured<'static>>())
    );
};
