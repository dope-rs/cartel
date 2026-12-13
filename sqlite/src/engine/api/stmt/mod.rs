use crate::{
    Error, api, catalogs,
    config::{self, Config},
    conn::app,
    runtime::local,
    sys,
};
use api::{exec, stmt, work};
use std::{mem, ptr, result};
use stmt::control::Program;

pub(crate) mod control;
use o3::alloc::array;

pub(in crate::engine) struct CatalogSql<'sql>(&'sql str);

impl<'sql> CatalogSql<'sql> {
    pub(in crate::engine) fn bytes(self) -> &'sql [u8] {
        self.0.as_bytes()
    }
}

const PERSIST: u32 = libsqlite3_sys::SQLITE_PREPARE_PERSISTENT;

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::align_of::<Prepared>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Prepared>() == word + 2 * mem::size_of::<u32>());
};

pub struct Prepared {
    statement: sys::Statement,
    parameters: u32,
    columns: u32,
}

impl Prepared {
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
        db: app::CatalogDb<'_>,
        work: &work::Work,
        sql: sys::Sql<'_>,
        params: [usize; P],
        columns: [usize; N],
    ) -> result::Result<Self, sys::Failure> {
        let compiled = sys::Statement::catalog(db, work, sql, PERSIST);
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
    stmt: &mut sys::Statement,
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

pub(crate) struct Slots<'slot, 'd, I: catalogs::Catalog, const READY: bool = false>(
    array::raw::Slots<'slot, local::Fields<'d, I>, READY>,
);

pub(crate) struct Last<'a>(array::raw::Position<'a, Prepared, true>);

impl<I: catalogs::Catalog> Slots<'_, '_, I> {
    pub(in crate::engine) fn prepare(
        &mut self,
        db: app::CatalogDb<'_>,
        work: &work::Work,
        config: &config::Config,
        used: &mut usize,
    ) -> Result<bool, sys::Failure> {
        let Some(position) = self.0.next_slot() else {
            return Ok(true);
        };
        let index = position.index();
        let stmt = if let Some(sql) = control::SQL.get(index) {
            let _grant = work.grant(work::Permission::Control);
            Prepared::new(db, work, *sql, [], [])?
        } else {
            let slot = index - control::SQL.len();
            let Some(meta) = I::STATEMENTS.get(slot) else {
                return Ok(true);
            };
            let stmt = Prepared::new(
                db,
                work,
                CatalogSql(meta.sql).into(),
                [meta.parameters],
                [meta.columns],
            )?;
            if meta.read_first && !stmt.statement.is_readonly() {
                stmt.statement.retire(work);
                return Err(crate::Error::WritableStatement { statement: slot }.into());
            }
            stmt
        };
        let required = *used + stmt.statement.bytes();
        let limit = config.native().stmt_bytes.get();
        if required > limit {
            stmt.statement.retire(work);
            return Err(crate::Error::StatementBytes {
                required,
                available: limit,
            }
            .into());
        }
        position.insert(stmt);
        *used = required;
        Ok(index + 1 == control::SQL.len() + I::STATEMENTS.len())
    }

    pub(in crate::engine) fn control<const SLOT: usize>(
        &mut self,
        work: &work::Work,
    ) -> Result<(), sys::Fault>
    where
        control::Control<SLOT>: control::Program<I>,
    {
        let stmt = self.select(&control::Control::<SLOT>);
        stmt.step::<I, control::Control<SLOT>, 0>(exec::Tx::NONE, work)?;
        stmt.reset::<I, control::Control<SLOT>, 0>(exec::Tx::NONE, work)
    }

    pub(crate) fn last(&mut self) -> Option<Last<'_>> {
        self.0.last().map(Last)
    }

    pub(crate) fn retire_all<const FORWARD: bool>(&mut self, work: &work::Work) {
        let entries = self.0.drain();
        if FORWARD {
            for entry in entries {
                entry.statement.retire(work);
            }
        } else {
            for entry in entries.rev() {
                entry.statement.retire(work);
            }
        }
    }
}

impl Last<'_> {
    pub(crate) fn retire(self, work: &work::Work) -> usize {
        let (stmt, index) = self.0.pop();
        stmt.statement.retire(work);
        index
    }
}

impl<'slot, 'd, I: catalogs::Catalog, const READY: bool> Slots<'slot, 'd, I, READY> {
    pub(crate) fn new(
        source: &'slot array::raw::Partition<local::Fields<'d, I>, app::Retired>,
    ) -> Self {
        let Some(slots) = source.try_slots() else {
            unreachable!("catalog")
        };
        Self(slots)
    }

    pub(in crate::engine::api) fn select<C: control::Program<I>>(
        &mut self,
        _: &C,
    ) -> &mut Prepared {
        let Some(stmt) = self.0.get_mut(C::SLOT) else {
            unreachable!("program")
        };
        stmt
    }
}
