use crate::{Error, api, catalogs, config::Config, sys};
use api::{exec, stmt, work};
use std::{mem, ptr, result};
use stmt::control::Program;

pub(crate) mod control;
pub(crate) mod raw;

pub(in crate::engine) struct CatalogSql<'sql>(&'sql str);

impl<'sql> CatalogSql<'sql> {
    pub(in crate::engine) fn bytes(self) -> &'sql [u8] {
        self.0.as_bytes()
    }
}

const PERSIST: u32 = libsqlite3_sys::SQLITE_PREPARE_PERSISTENT;

pub(crate) fn bytes(items: usize) -> Option<usize> {
    let slots = items.checked_mul(mem::size_of::<Prepared<'_>>())?;
    slots
        .checked_add(mem::size_of::<usize>())?
        .checked_next_multiple_of(crate::runtime::raw::Span::ALIGNMENT)
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::align_of::<Prepared<'_>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Prepared<'_>>() == word + 2 * mem::size_of::<u32>());
};

pub struct Prepared<'connection> {
    statement: sys::Statement<'connection>,
    parameters: u32,
    columns: u32,
}

impl<'connection> Prepared<'connection> {
    pub(crate) fn bind<I: catalogs::Catalog, C: Program<I>, P: api::Bind>(
        &mut self,
        params: P,
        config: &Config,
    ) -> result::Result<(), crate::Error> {
        let expected = if C::PARAMETERS == usize::MAX {
            self.parameters as usize
        } else {
            C::PARAMETERS
        };
        if P::COUNT != expected {
            return Err(Error::arity(P::COUNT, expected, config.params()));
        }
        let result = params.bind(&mut self.statement.binder(config.param_bytes()), 1);
        if result.is_err() {
            self.clear_for::<I, C>();
        }
        result
    }

    pub(in crate::engine::api) fn check_cols<const CURRENT: bool>(
        &self,
        expected: Option<usize>,
        declared: usize,
    ) -> result::Result<(), crate::Error> {
        let Some(expected) = expected else {
            return Ok(());
        };
        let actual = match (CURRENT, declared) {
            (true, _) => self.statement.columns() as usize,
            (false, usize::MAX) => self.columns(),
            (false, known) => known,
        };
        if actual != expected {
            return Err(crate::Error::ColumnCount { expected, actual });
        }
        Ok(())
    }

    pub(in crate::engine::api) fn columns(&self) -> usize {
        self.columns as usize
    }

    pub(in crate::engine::api) fn changes(&self) -> u64 {
        self.statement.changes()
    }

    pub(crate) const fn as_non_null(&self) -> ptr::NonNull<libsqlite3_sys::sqlite3_stmt> {
        self.statement.raw
    }

    fn new<const P: usize, const N: usize>(
        db: &'connection sys::Connection,
        work: &work::Work,
        sql: sys::Sql<'_>,
        params: [usize; P],
        columns: [usize; N],
    ) -> result::Result<Self, sys::Failure> {
        let compiled = sys::Statement::prepare(db, work, sql, PERSIST);
        let work = work.charge::<1>();
        let stmt = compiled.map_err(|error| sys::Failure::from(error).charged(work))?;
        match stmt
            .shape(params, columns)
            .and_then(|shape| work.output(shape))
        {
            Ok((params, columns)) => Ok(Self {
                statement: stmt,
                parameters: params,
                columns,
            }),
            Err(error) => {
                stmt.retire(work);
                Err(error)
            }
        }
    }

    pub(crate) fn step<I: catalogs::Catalog, C: Program<I>, const N: usize>(
        &mut self,
        txn: exec::Tx<'_, N>,
        work: &work::Work,
    ) -> Result<sys::Step, sys::Fault> {
        step::<I, C, N>(&mut self.statement, txn, work)
    }

    pub(in crate::engine) fn reset<I: catalogs::Catalog, C: Program<I>, const N: usize>(
        &mut self,
        txn: exec::Tx<'_, N>,
        work: &work::Work,
    ) -> Result<(), sys::Fault> {
        let code = self.statement.reset();
        self.clear_for::<I, C>();
        if code == libsqlite3_sys::SQLITE_OK {
            Ok(())
        } else {
            let fault = sys::Fault::new(sys::Action::Reset, sys::Code::new(code));
            Err(txn.failure::<I, C, false>(&mut self.statement, work, fault))
        }
    }

    pub(in crate::engine::api) fn clear_for<I: catalogs::Catalog, C: Program<I>>(&mut self) {
        if C::PARAMETERS != 0 && (C::PARAMETERS != usize::MAX || self.parameters != 0) {
            self.statement.clear();
        }
    }
}

fn step<I: catalogs::Catalog, C: Program<I>, const N: usize>(
    stmt: &mut sys::Statement<'_>,
    tx: exec::Tx<'_, N>,
    work: &work::Work,
) -> Result<sys::Step, sys::Fault> {
    let _grant = (C::CONTROL && C::SLOT == 0).then(|| work.grant(work::Permission::Control));
    let code = if C::CONTROL && C::SLOT != 0 {
        work.ending.step(stmt)
    } else {
        stmt.step()
    };
    sys::Step::try_from(code).map_err(|fault| tx.failure::<I, C, true>(stmt, work, fault))
}
