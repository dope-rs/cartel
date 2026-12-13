use crate::{
    Error,
    api::{stmt, work::Scope},
    catalogs::Catalog,
    conn::app,
    limits,
    runtime::local,
};

use o3::alloc::array;
type Source<'d, I> = array::raw::Partition<local::Fields<'d, I>, app::Retired>;

/// Sole authority over one state's work scope and statement slots.
#[must_use]
pub(in crate::engine) struct Claim<'s, 'd, I: Catalog>(&'s Source<'d, I>);

impl<'s, 'd, I: Catalog> Claim<'s, 'd, I> {
    /// Only an idle scope admits a claim, and only that claim's end returns it to idle.
    pub(in crate::engine) fn admit(
        source: &'s Source<'d, I>,
        quota: limits::Progress,
    ) -> Result<Self, Error> {
        if source.work.scope.get() != Scope::Idle {
            return Err(Error::ReentrantQuery);
        }
        source.work.start(quota);
        Ok(Self(source))
    }

    pub(in crate::engine) fn seize<const FORCED: bool>(owner: app::Retirement<'s, 'd, I>) -> Self {
        if FORCED {
            owner.0.work.end();
        }
        Self(owner.0)
    }

    pub(in crate::engine) fn slots(&mut self) -> stmt::Slots<'_, 'd, I> {
        stmt::Slots::new(self.0)
    }

    pub(in crate::engine::api) fn ready(&mut self) -> stmt::Slots<'_, 'd, I, true> {
        stmt::Slots::new(self.0)
    }

    pub(in crate::engine) fn end(self) {
        self.0.work.end();
    }

    pub(in crate::engine) fn finish(self) {
        self.0.retry.finish();
        self.end();
    }
}
