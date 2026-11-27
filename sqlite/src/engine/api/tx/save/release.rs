use crate::{api, catalogs, config};
use api::{stmt, tx::save::Live, work};
use std::{convert::Infallible, mem};
use stmt::{
    access::{Access, Authority},
    target,
};

/// Settles forgotten descendants before controlling the owned savepoint.
pub(super) struct Release<'live, const ROLLBACK: bool> {
    source: &'live work::Work,
    depth: work::Count,
}

pub(super) struct Completion<'live, const ROLLBACK: bool> {
    release: work::raw::Release<'live>,
    done: bool,
}

impl<'live, const ROLLBACK: bool> Release<'live, ROLLBACK> {
    pub(super) fn new<I: catalogs::Catalog>(live: &'live Live<'_, '_, '_, I>) -> Self {
        Self {
            source: live.source,
            depth: live.depth,
        }
    }
}

impl<'live, I: catalogs::Catalog, const ROLLBACK: bool> target::Target<I>
    for Release<'live, ROLLBACK>
{
    type Access = Completion<'live, ROLLBACK>;
    type Error = Infallible;
    const PARAMETERS: usize = 0;

    fn access(&self, _: &work::Work, _: &config::Config) -> Result<Self::Access, Infallible> {
        // SAFETY: this target borrows the Live owner paired with this State. Execute
        // drained pending work and admitted progress; its loan excludes depth changes.
        let release = unsafe { work::raw::Release::new(&self.source.depth) };
        let done = release.depth() == self.depth;
        Ok(Completion { release, done })
    }

    fn statement<'query>(
        self,
        statements: &'query mut stmt::Storage<I>,
        access: &Self::Access,
    ) -> &'query mut stmt::Prepared<'query> {
        let slot = if ROLLBACK && access.done {
            stmt::Slot::RollbackTo
        } else {
            stmt::Slot::Release
        };
        &mut statements.controls()[slot as usize]
    }
}

impl<const ROLLBACK: bool> Access for Completion<'_, ROLLBACK> {
    type Output<T> = bool;
    const AUTHORIZATION: Authority = Authority::Control;

    fn complete<T>(self, _: &work::Work, _: T) -> bool {
        if !ROLLBACK || !self.done {
            self.release.close();
        }
        self.done
    }
}

const _: () = assert!(mem::size_of::<Release<'_, false>>() == 2 * mem::size_of::<usize>());
