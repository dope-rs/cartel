use crate::api::exec;
use crate::{catalogs, config, sys::Sql};

pub(crate) struct Control<const SLOT: usize>;

pub(crate) trait Program<I: catalogs::Catalog> {
    const SLOT: usize;
    const PARAMETERS: usize;
    const COLUMNS: usize;
    const CONTROL: bool = false;
    const COMMIT: bool = false;
    const READ_FIRST: bool = false;
}

impl<I: catalogs::Catalog, const SLOT: usize> Program<I> for exec::Statement<I, SLOT> {
    const SLOT: usize = config::CONTROL_STATEMENT_ITEMS + SLOT;
    const PARAMETERS: usize = I::STATEMENTS[SLOT].parameters;
    const COLUMNS: usize = I::STATEMENTS[SLOT].columns;
    const READ_FIRST: bool = I::STATEMENTS[SLOT].read_first;
}

impl<I: catalogs::Catalog, const SLOT: usize> Program<I> for Control<SLOT> {
    const SLOT: usize = SLOT;
    const PARAMETERS: usize = 0;
    const COLUMNS: usize = 0;
    const CONTROL: bool = true;
    const COMMIT: bool = SLOT == 1;
}

const DEFERRED: &std::ffi::CStr = c"BEGIN DEFERRED";
pub(super) const SQL: [Sql<'_>; config::CONTROL_STATEMENT_ITEMS] =
    [Sql::fixed(DEFERRED), Sql::fixed(c"COMMIT"), Sql::ROLLBACK];
pub(crate) const MAX_SQL_BYTES: usize = DEFERRED.count_bytes();
