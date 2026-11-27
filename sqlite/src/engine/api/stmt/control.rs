use crate::api::{exec, stmt, work};
use crate::{catalogs, config, sys};
use std::convert::Infallible;
use stmt::access;
use stmt::target::Target;
use work::cleanup::Cleanup;

pub(crate) type Controls<'connection> =
    [stmt::Prepared<'connection>; config::CONTROL_STATEMENT_ITEMS];

#[derive(Clone, Copy)]
#[repr(u8)]
pub(crate) enum Slot {
    Begin,
    Commit,
    Rollback,
    Savepoint,
    Release,
    RollbackTo,
}

#[repr(transparent)]
pub(crate) struct Control<const RETRY: bool, S = Slot>(S);

pub(crate) const BEGIN: Control<false> = Control(Slot::Begin);
pub(crate) const COMMIT: Control<true, ()> = Control(());
pub(crate) const ROLLBACK: Control<false> = Control(Slot::Rollback);

pub(super) const SQL: [&str; config::CONTROL_STATEMENT_ITEMS] = {
    let mut sql = [""; config::CONTROL_STATEMENT_ITEMS];
    sql[Slot::Begin as usize] = "BEGIN DEFERRED";
    sql[Slot::Commit as usize] = "COMMIT";
    sql[Slot::Rollback as usize] = "ROLLBACK";
    sql[Slot::Savepoint as usize] = "SAVEPOINT \"__cartel\"";
    sql[Slot::Release as usize] = "RELEASE \"__cartel\"";
    sql[Slot::RollbackTo as usize] = "ROLLBACK TO \"__cartel\"";
    sql
};
pub(crate) const MAX_SQL_BYTES: usize = SQL[Slot::RollbackTo as usize].len();

impl From<()> for Slot {
    fn from(_: ()) -> Self {
        Self::Commit
    }
}

impl<const RETRY: bool, S: Into<Slot>> Control<RETRY, S> {
    pub(crate) fn execute(
        self,
        slots: &mut Controls<'_>,
        work: &work::Work,
    ) -> Result<(), sys::Fault> {
        let _grant = work.meter.grant();
        let access = access::Control::<RETRY>(());
        let slot: Slot = self.0.into();
        let statement = &mut slots[slot as usize];
        statement.step(&access, exec::Tx::NONE, work)?;
        statement.reset(&access, exec::Tx::NONE, work)
    }
}

impl Cleanup {
    pub(in crate::engine::api) fn execute(
        &self,
        slots: &mut Controls<'_>,
        work: &work::Work,
    ) -> Result<(), sys::Fault> {
        Control::<false>(self.control()).execute(slots, work)
    }
}

impl<I: catalogs::Catalog, const RETRY: bool, S: Into<Slot>> Target<I> for Control<RETRY, S> {
    type Access = access::Control<RETRY>;
    type Error = Infallible;
    const PARAMETERS: usize = 0;

    fn access(&self, _: &work::Work, _: &config::Config) -> Result<Self::Access, Infallible> {
        Ok(access::Control(()))
    }

    fn statement<'query>(
        self,
        statements: &'query mut stmt::Storage<I>,
        _: &Self::Access,
    ) -> &'query mut stmt::Prepared<'query> {
        let slot: Slot = self.0.into();
        &mut statements.controls()[slot as usize]
    }
}

const _: () = {
    assert!(size_of::<Control<false>>() == 1);
    assert!(size_of::<Control<true, ()>>() == 0);
};
