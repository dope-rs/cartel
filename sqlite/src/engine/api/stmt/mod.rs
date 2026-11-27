pub(crate) use crate::sys::Step;
use crate::{
    api::{self, stmt},
    catalogs, config, sys,
};
use api::{exec, work};
use std::{marker, mem, ptr, result};
use stmt::access::{Access, Authority};

pub(crate) mod access;
mod binder;
pub(crate) mod control;
mod storage;
pub(crate) use binder::Binder;
pub(crate) use control::{Controls, Slot};
pub(crate) use storage::Storage;
pub(crate) mod target;

pub(crate) enum Inventory {
    Empty,
    Populated,
}

impl<I: catalogs::Catalog> Storage<I> {
    pub(crate) fn prepare(
        &mut self,
        db: &sys::Connection,
        work: &work::Work,
        capacity: config::Capacity,
        used: &mut usize,
    ) -> result::Result<bool, sys::Failure> {
        let index = self.len();
        let statement = if let Some(sql) = control::SQL.get(index) {
            let _grant = work.meter.grant();
            persistent(db, work, sql, 0, 0)?
        } else {
            // SAFETY: this sole opening owner retains the next vacant catalog slot.
            let meta = unsafe { I::STATEMENTS.get_unchecked(index - control::SQL.len()) };
            persistent(db, work, meta.sql, meta.parameters, meta.columns)?
        };
        let required = *used + statement.prepared.bytes();
        let limit = capacity.get();
        if required > limit {
            return Err(crate::Error::StatementBytes {
                required,
                available: limit,
            }
            .into());
        }
        // SAFETY: this prefix still owns index and its original admitted capacity.
        unsafe { self.insert(index, statement) };
        *used = required;
        Ok(index + 1 == control::SQL.len() + I::STATEMENTS.len())
    }
}

fn persistent<'connection>(
    db: &'connection sys::Connection,
    work: &'connection work::Work,
    sql: &str,
    params: usize,
    columns: usize,
) -> result::Result<Temporary<'connection>, sys::Failure> {
    let prepared = Prepared::new::<{ libsqlite3_sys::SQLITE_PREPARE_PERSISTENT }>(
        db, work, sql, params, columns,
    );
    let work = work.charge();
    work.output(prepared.map_err(|error| error.charged(work))?)
}

pub(crate) fn bytes(items: usize) -> Option<usize> {
    let slots = items.checked_mul(mem::size_of::<Prepared<'_>>())?;
    slots
        .checked_add(mem::size_of::<usize>())?
        .checked_next_multiple_of(crate::runtime::raw::Span::ALIGNMENT)
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::align_of::<Prepared<'static>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Prepared<'static>>() == word + 2 * mem::size_of::<u32>());
};

pub(crate) struct Temporary<'connection> {
    pub(crate) prepared: Prepared<'connection>,
    work: &'connection work::Work,
}

impl Temporary<'_> {
    pub(crate) fn finish(self) -> result::Result<(), crate::Error> {
        let owned = mem::ManuallyDrop::new(self);
        match sys::finalize(owned.prepared.statement) {
            Some(fault) => Err(fault.into_error()),
            None => Ok(()),
        }
    }
}

impl Drop for Temporary<'_> {
    fn drop(&mut self) {
        retire(self.prepared.statement, self.work);
    }
}

pub(crate) struct Prepared<'connection> {
    statement: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>,
    parameters: u32,
    columns: u32,
    connection: marker::PhantomData<&'connection crate::sys::Connection>,
}

impl<'connection> Prepared<'connection> {
    pub(crate) fn bind<P: api::Bind>(
        &mut self,
        params: P,
        config: &config::Config,
        declared: usize,
    ) -> result::Result<(), crate::Error> {
        let expected = if declared == usize::MAX {
            self.params()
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
            let mut binder = Binder::new(self, config.param_bytes());
            params.bind(&mut binder, 1)
        };
        if let Err(error) = result {
            self.clear();
            return Err(error);
        }
        Ok(())
    }

    pub(in crate::engine::api) fn check_columns<const CURRENT: bool>(
        &self,
        expected: usize,
        declared: usize,
    ) -> result::Result<(), crate::Error> {
        let actual = if !CURRENT && declared != usize::MAX {
            declared
        } else {
            self.columns::<CURRENT>()
        };
        if actual != expected {
            return Err(crate::Error::ColumnCount { expected, actual });
        }
        Ok(())
    }

    pub(crate) const fn as_non_null(&self) -> ptr::NonNull<libsqlite3_sys::sqlite3_stmt> {
        self.statement
    }

    pub(in crate::engine::api) fn transaction(&self) -> sys::Tx {
        // SAFETY: this prepared owner retains its live statement and original database.
        unsafe { sys::statement_tx(self.statement) }
    }

    pub(crate) fn new<const FLAGS: u32>(
        db: &'connection crate::sys::Connection,
        work: &'connection work::Work,
        sql: &str,
        params: usize,
        columns: usize,
    ) -> result::Result<Temporary<'connection>, sys::Failure> {
        let sql = crate::sys::Sql::new(sql)?;
        let stmt = sql
            .prepare(db, work, FLAGS)
            .map_err(sys::Failure::from)?
            .into_raw();
        let mut pending = Temporary {
            prepared: Self {
                statement: stmt,
                parameters: 0,
                columns: 0,
                connection: marker::PhantomData,
            },
            work,
        };
        let prepared = &mut pending.prepared;
        // SAFETY: this prepared owner retains the live statement and database.
        prepared.parameters = unsafe { sys::statement_parameters(stmt, params) }?;
        prepared.columns = unsafe { sys::statement_columns(stmt) };
        if columns != usize::MAX && prepared.columns as usize != columns {
            return Err(crate::Error::ColumnCount {
                expected: columns,
                actual: prepared.columns as usize,
            }
            .into());
        }
        Ok(pending)
    }

    /// Samples only fresh persistent preparations, before binding or stepping.
    /// Persistent preparation excludes lookaside; every counted allocation is
    /// owned by the retained Core arena admitted at no more than i32::MAX bytes.
    fn bytes(&self) -> usize {
        let bytes = unsafe {
            libsqlite3_sys::sqlite3_stmt_status(
                self.statement.as_ptr(),
                libsqlite3_sys::SQLITE_STMTSTATUS_MEMUSED,
                0,
            )
        };
        bytes as usize
    }

    fn params(&self) -> usize {
        self.parameters as usize
    }

    fn columns<const CURRENT: bool>(&self) -> usize {
        if !CURRENT {
            return self.columns as usize;
        }
        // SAFETY: this owner retains the live statement and original database.
        unsafe { sys::statement_columns(self.statement) as usize }
    }

    #[inline(always)]
    pub(crate) fn step<A: Access, const N: usize>(
        &mut self,
        access: &A,
        txn: exec::Tx<'_, N>,
        work: &work::Work,
    ) -> Result<Step, sys::Fault> {
        let code = unsafe { libsqlite3_sys::sqlite3_step(self.statement.as_ptr()) };
        match sys::step_result(code) {
            Ok(step) => Ok(step),
            Err(code) => {
                // SAFETY: this owner retains the failed statement and connection.
                // The admitted native build repeats this step failure on reset;
                // its built-in cleanup cannot replace it with a new error.
                unsafe { libsqlite3_sys::sqlite3_reset(self.statement.as_ptr()) };
                Err(txn.failure(self, work, access, sys::Action::Step, code))
            }
        }
    }

    pub(in crate::engine) fn reset<A: Access, const N: usize>(
        &mut self,
        access: &A,
        txn: exec::Tx<'_, N>,
        work: &work::Work,
    ) -> Result<(), sys::Fault> {
        let code = unsafe { libsqlite3_sys::sqlite3_reset(self.statement.as_ptr()) };
        self.clear_for(access);
        if code == libsqlite3_sys::SQLITE_OK {
            Ok(())
        } else {
            Err(txn.failure(self, work, access, sys::Action::Reset, sys::Code::new(code)))
        }
    }

    pub(in crate::engine::api) fn clear_for<A: Access>(&mut self, _: &A) {
        if matches!(A::AUTHORIZATION, Authority::Plain) {
            self.clear();
        }
    }

    fn clear(&mut self) {
        // SAFETY: this owner retains its admitted live, nonnull statement.
        // libsqlite3-sys 0.38.1's native clear only fails its null-handle check.
        unsafe { libsqlite3_sys::sqlite3_clear_bindings(self.statement.as_ptr()) };
    }
}

fn retire(statement: ptr::NonNull<libsqlite3_sys::sqlite3_stmt>, work: &work::Work) {
    if let Some(fault) = sys::finalize(statement) {
        work.finalized(fault);
    }
}
