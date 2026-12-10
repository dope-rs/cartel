use crate::{
    Error,
    api::{
        stmt::{self, control::Program},
        work::Scope,
    },
    catalogs::Catalog,
    limits,
    runtime::local,
};

/// Sole authority over one state's work scope and statement slots.
#[must_use]
pub(in crate::engine) struct Claim<'s, 'd, I: Catalog>(&'s local::State<'d, I>);

impl<'s, 'd, I: Catalog> Claim<'s, 'd, I> {
    /// Only an idle scope admits a claim, and only that claim's end returns it to idle.
    pub(in crate::engine) fn admit(
        source: &'s local::State<'d, I>,
        quota: limits::Progress,
    ) -> Result<Self, Error> {
        if source.work.scope.get() != Scope::Idle {
            return Err(Error::ReentrantQuery);
        }
        source.work.start(quota);
        Ok(Self(source))
    }

    /// # Safety
    /// Every client of this state has ended, and no other claim on it is used while this one lives.
    pub(in crate::engine) unsafe fn seize(source: &'s local::State<'d, I>) -> Self {
        Self(source)
    }

    pub(in crate::engine) fn slots(&mut self) -> stmt::raw::Slots<'_, I> {
        // SAFETY: this is the state's only usable claim, and its exclusive borrow admits one loan at a time.
        unsafe { self.0.statements.loan() }
    }

    pub(in crate::engine) fn select<C: Program<I>>(&mut self) -> &mut stmt::Prepared<'s> {
        // SAFETY: as for `slots`; the consumed loan lives on only in this exclusive borrow.
        unsafe { self.0.statements.loan() }.into_slot::<C>()
    }

    pub(in crate::engine) fn end(self) {
        self.0.work.end();
    }

    pub(in crate::engine) fn finish(self) {
        self.0.retry.finish();
        self.end();
    }
}
