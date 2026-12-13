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
    const SLOT: usize = config::CTRL_STMTS + SLOT;
    const PARAMETERS: usize = I::STATEMENTS[SLOT].parameters;
    const COLUMNS: usize = I::STATEMENTS[SLOT].columns;
    const READ_FIRST: bool = I::STATEMENTS[SLOT].read_first;
}

impl<I: catalogs::Catalog> Program<I> for Control<0> {
    const SLOT: usize = 0;
    const PARAMETERS: usize = 0;
    const COLUMNS: usize = 0;
    const CONTROL: bool = true;
}

impl<I: catalogs::Catalog> Program<I> for Control<1> {
    const SLOT: usize = 1;
    const PARAMETERS: usize = 0;
    const COLUMNS: usize = 0;
    const CONTROL: bool = true;
    const COMMIT: bool = true;
}

impl<I: catalogs::Catalog> Program<I> for Control<2> {
    const SLOT: usize = 2;
    const PARAMETERS: usize = 0;
    const COLUMNS: usize = 0;
    const CONTROL: bool = true;
}

const DEFERRED: &std::ffi::CStr = c"BEGIN DEFERRED";
pub(super) const SQL: [Sql<'_>; config::CTRL_STMTS] =
    [Sql::fixed(DEFERRED), Sql::fixed(c"COMMIT"), Sql::ROLLBACK];
pub(crate) const MAX_SQL_LEN: usize = DEFERRED.count_bytes();
