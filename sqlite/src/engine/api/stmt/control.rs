use crate::api::{exec, stmt, work};
use crate::{catalogs, config, sys};

pub(crate) type Controls<'connection> =
    [stmt::Prepared<'connection>; config::CONTROL_STATEMENT_ITEMS];

pub(crate) struct Control<const SLOT: usize>;

pub(crate) trait Program<I: catalogs::Catalog> {
    const SLOT: usize;
    const PARAMETERS: usize;
    const COLUMNS: usize;
    const CONTROL: bool;
    const COMMIT: bool;
}

impl<I: catalogs::Catalog, const SLOT: usize> Program<I> for catalogs::Statement<I, SLOT> {
    const SLOT: usize = config::CONTROL_STATEMENT_ITEMS + SLOT;
    const PARAMETERS: usize = I::STATEMENTS[SLOT].parameters;
    const COLUMNS: usize = I::STATEMENTS[SLOT].columns;
    const CONTROL: bool = false;
    const COMMIT: bool = false;
}

impl<I: catalogs::Catalog, const SLOT: usize> Program<I> for Control<SLOT> {
    const SLOT: usize = SLOT;
    const PARAMETERS: usize = 0;
    const COLUMNS: usize = 0;
    const CONTROL: bool = true;
    const COMMIT: bool = SLOT == 1;
}

pub(super) const SQL: [&str; config::CONTROL_STATEMENT_ITEMS] =
    ["BEGIN DEFERRED", "COMMIT", "ROLLBACK"];
pub(crate) const MAX_SQL_BYTES: usize = SQL[0].len();

pub(crate) fn execute<const SLOT: usize>(
    slots: &mut Controls<'_>,
    work: &work::Work,
) -> Result<(), sys::Fault> {
    let _grant = work.meter.grant();
    let statement = &mut slots[SLOT];
    statement.step::<catalogs::Empty, Control<SLOT>, 0>(exec::Tx::NONE, work)?;
    statement.reset::<catalogs::Empty, Control<SLOT>, 0>(exec::Tx::NONE, work)
}
