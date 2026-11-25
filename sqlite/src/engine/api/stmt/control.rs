use crate::api::{self, exec, stmt, work};
use crate::{catalogs, config, sys};
use stmt::access;
use stmt::target::Target;
use work::cleanup::Cleanup;
use work::guard::{self, call};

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

impl Slot {
    pub(crate) fn bind<'a, 'connection, P: api::Bind>(
        self,
        slots: &'a mut Controls<'connection>,
        params: P,
        config: &config::Config,
    ) -> Result<stmt::Bound<'a, 'connection, P>, crate::Error> {
        stmt::Bound::new(&mut slots[self as usize], params, config, 0)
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

    fn bind<'query, 'connection, P: api::Bind>(
        self,
        engine: &'query mut stmt::Engine<'connection, I>,
        params: P,
        config: &config::Config,
        _: &guard::Guard<'_, call::Call>,
    ) -> Result<(stmt::Bound<'query, 'connection, P>, Self::Access), crate::Error> {
        let slot: Slot = self.0.into();
        let bound = slot.bind(engine.controls(), params, config)?;
        Ok((bound, access::Control(())))
    }
}

const _: () = {
    assert!(size_of::<Control<false>>() == 1);
    assert!(size_of::<Control<true, ()>>() == 0);
};
