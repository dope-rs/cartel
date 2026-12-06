use crate::{
    api::{self, stmt},
    catalogs, config, sys,
};
use api::{exec, work};
use std::{mem, ptr, result};
use stmt::control::Program;

pub(crate) mod control;
pub(in crate::engine) mod owned;
pub(crate) mod raw;

pub(in crate::engine) struct CatalogSql<'sql>(&'sql str);

impl<'sql> CatalogSql<'sql> {
    pub(in crate::engine) fn bytes(self) -> &'sql [u8] {
        self.0.as_bytes()
    }
}

fn persistent<'connection>(
    db: &'connection sys::Connection,
    work: &work::Work,
    sql: CatalogSql<'_>,
    params: usize,
    columns: usize,
) -> result::Result<Prepared<'connection>, sys::Failure> {
    let prepared = Prepared::new::<{ libsqlite3_sys::SQLITE_PREPARE_PERSISTENT }>(
        db,
        work,
        sql.into(),
        params,
        columns,
    );
    let work = work.charge();
    let prepared = prepared.map_err(|error| error.charged(work))?;
    if let Err(error) = work.output(()) {
        prepared.statement.retire(work);
        return Err(error);
    }
    Ok(prepared)
}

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
    pub(crate) fn bind<P: api::Bind>(
        &mut self,
        params: P,
        config: &config::Config,
        declared: usize,
    ) -> result::Result<(), crate::Error> {
        let expected = if declared == usize::MAX {
            self.parameters as usize
        } else {
            declared
        };
        if P::COUNT != expected {
            let limit = config.params();
            if P::COUNT > limit {
                return Err(crate::Error::ParameterItems {
                    required: P::COUNT,
                    available: limit,
                });
            }
            return Err(crate::Error::ParameterCount {
                expected,
                actual: P::COUNT,
            });
        }
        let result = {
            let mut binder = self.statement.binder(config.param_bytes());
            params.bind(&mut binder, 1)
        };
        if let Err(error) = result {
            self.statement.clear();
            return Err(error);
        }
        Ok(())
    }

    pub(in crate::engine::api) fn check_cols<const CURRENT: bool>(
        &self,
        expected: usize,
        declared: usize,
    ) -> result::Result<(), crate::Error> {
        let actual = if CURRENT {
            self.statement.columns() as usize
        } else if declared == usize::MAX {
            self.columns as usize
        } else {
            declared
        };
        if actual != expected {
            return Err(crate::Error::ColumnCount { expected, actual });
        }
        Ok(())
    }

    pub(crate) const fn as_non_null(&self) -> ptr::NonNull<libsqlite3_sys::sqlite3_stmt> {
        self.statement.as_non_null()
    }

    pub(in crate::engine) fn transaction(&self) -> sys::Tx {
        self.statement.transaction()
    }

    fn new<const FLAGS: u32>(
        db: &'connection sys::Connection,
        work: &work::Work,
        sql: sys::Sql<'_>,
        params: usize,
        columns: usize,
    ) -> result::Result<Self, sys::Failure> {
        let stmt = sys::Statement::prepare(db, work, sql, FLAGS)?;
        match stmt.shape(params, columns) {
            Ok((params, columns)) => Ok(Self {
                statement: stmt,
                parameters: params,
                columns,
            }),
            Err(error) => {
                stmt.retire(work);
                Err(error.into())
            }
        }
    }

    pub(crate) fn step<I: catalogs::Catalog, C: Program<I>, const N: usize>(
        &mut self,
        txn: exec::Tx<'_, N>,
        work: &work::Work,
    ) -> Result<sys::Step, sys::Fault> {
        let _grant = (C::CONTROL && C::SLOT == 0).then(|| work.grant(work::Permission::Control));
        let result = if C::CONTROL && C::SLOT != 0 {
            work.ending.step(&mut self.statement)
        } else {
            self.statement.step()
        };
        match result {
            Ok(step) => Ok(step),
            Err(code) => {
                self.statement.reset();
                Err(txn.failure::<I, C>(self, work, sys::Action::Step, code))
            }
        }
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
            Err(txn.failure::<I, C>(self, work, sys::Action::Reset, sys::Code::new(code)))
        }
    }

    pub(in crate::engine::api) fn clear_for<I: catalogs::Catalog, C: Program<I>>(&mut self) {
        if C::PARAMETERS != 0 {
            self.statement.clear();
        }
    }
}
