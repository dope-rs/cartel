use crate::runtime::slot;
pub(crate) use crate::sys::Step;
use crate::{
    api::{self, stmt},
    catalogs, config, sys,
};
use api::{exec, work};
use dope_core::driver::schedule::clock;
use dope_runtime::executor::{boot, root};
use guard::open;
use std::{marker, mem, ptr, result, task};
use stmt::access::{Access, Authority};
use work::guard;

pub(crate) mod access;
mod binder;
mod bound;
pub(crate) mod control;
mod storage;
pub(crate) use binder::Binder;
pub(crate) use bound::Bound;
pub(crate) use control::{Controls, Slot};
pub(crate) use storage::{Retirement, Storage};
pub(crate) mod target;

pub(crate) enum Inventory {
    Empty,
    Populated,
}

pub(crate) struct Engine<'connection, I: catalogs::Catalog> {
    statements: Retirement<'connection>,
    connection: &'connection crate::sys::Connection,
    marker: marker::PhantomData<I>,
}

impl<'connection, I: catalogs::Catalog> Engine<'connection, I> {
    pub(crate) fn transaction(&self) -> sys::Tx {
        self.connection.transaction()
    }

    pub(crate) fn controls(&mut self) -> &mut Controls<'connection> {
        // SAFETY: Engine retains the complete catalog; its first slots are
        // exactly the fixed control programs in control::SQL order.
        unsafe { &mut *self.statements.entries().cast::<Controls<'connection>>() }
    }

    pub(crate) fn retire(self) -> Retirement<'connection> {
        self.statements
    }

    fn lease<Q: catalogs::TypedQuery>(
        &mut self,
        key: catalogs::Statement<I, Q>,
    ) -> &mut Prepared<'connection>
    where
        I: catalogs::HasQuery<Q>,
    {
        let slot = key.slot();
        let index = config::CONTROL_STATEMENT_ITEMS + slot;
        // SAFETY: admission binds this key to I, and this completed owner retains
        // every initialized control and catalog slot until consuming retirement.
        unsafe { &mut *self.statements.entries().add(index) }
    }
}

pub(crate) struct Prepare<'connection, I: catalogs::Catalog> {
    statements: Retirement<'connection>,
    connection: &'connection crate::sys::Connection,
    capacity: config::Capacity,
    used: usize,
    marker: marker::PhantomData<I>,
}

pub(crate) enum Catalog<'connection, I: catalogs::Catalog, T> {
    Prepare(Prepare<'connection, I>),
    Commit(Engine<'connection, I>, T),
    Failing(Retirement<'connection>, crate::Error),
}

impl<'connection, I: catalogs::Catalog, T: Copy + Into<crate::open::schema::Transaction>>
    Catalog<'connection, I, T>
{
    /// # Safety
    /// The sole opening admission retains this database and its fresh, empty
    /// catalog storage together until every prepared statement is released.
    pub(crate) unsafe fn new(
        db: &'connection crate::sys::Connection,
        storage: &'connection mut Storage<I>,
        work: &'connection work::Work,
        bytes: config::Capacity,
    ) -> Self {
        Self::Prepare(Prepare {
            statements: Retirement::new(storage, work),
            connection: db,
            capacity: bytes,
            used: 0,
            marker: marker::PhantomData,
        })
    }

    pub(crate) fn failed(self, error: crate::Error) -> Self {
        match self {
            Self::Prepare(prepare) => Self::Failing(prepare.statements, error),
            Self::Commit(engine, _) => Self::Failing(engine.retire(), error),
            prior @ Self::Failing(..) => prior,
        }
    }

    pub(crate) fn poll<'d: 'connection, S: crate::open::schema::Setup<Transaction = T>>(
        self,
        owner: &mut slot::Owner<'connection, 'd, I>,
        budget: root::Budget<'_, 'd>,
        now: clock::Moment<'d>,
    ) -> boot::Poll<Self, Result<Engine<'connection, I>, crate::Error>> {
        let (mut statements, error) = 'failed: {
            let (mut engine, transaction) = 'complete: {
                match self {
                    Self::Prepare(mut prepare) => loop {
                        match prepare.insert(&owner.guard) {
                            Ok(true) => {
                                let engine = Engine {
                                    statements: prepare.statements,
                                    connection: prepare.connection,
                                    marker: marker::PhantomData,
                                };
                                let Some(transaction) = S::TRANSACTION else {
                                    return boot::Poll::Ready(Ok(engine));
                                };
                                if budget.try_continue().is_none() {
                                    return boot::Poll::Pending(Self::Commit(engine, transaction));
                                }
                                break 'complete (engine, transaction);
                            }
                            Ok(false) => {}
                            Err(sys::Failure::Native(fault)) if fault.is_busy() => {
                                match slot::defer(
                                    fault,
                                    owner.retry(),
                                    now,
                                    budget.target().into(),
                                ) {
                                    task::Poll::Ready(Ok(())) => {}
                                    task::Poll::Pending => {
                                        return boot::Poll::Pending(Self::Prepare(prepare));
                                    }
                                    task::Poll::Ready(Err(error)) => {
                                        break 'failed (prepare.statements, error);
                                    }
                                }
                            }
                            Err(failure) => break 'failed (prepare.statements, failure.finish()),
                        }
                        if budget.try_continue().is_none() {
                            return boot::Poll::Pending(Self::Prepare(prepare));
                        }
                    },
                    Self::Commit(engine, transaction) => (engine, transaction),
                    Self::Failing(statements, error) => break 'failed (statements, error),
                }
            };
            loop {
                let fault = match owner.commit(&mut engine, transaction.into()) {
                    Ok(()) => return boot::Poll::Ready(Ok(engine)),
                    Err(sys::Failure::Native(fault)) if fault.is_busy() => fault,
                    Err(failure) => break 'failed (engine.retire(), failure.finish()),
                };
                match slot::defer(fault, owner.retry(), now, budget.target().into()) {
                    task::Poll::Ready(Ok(())) if budget.try_continue().is_some() => {}
                    task::Poll::Ready(Err(error)) => break 'failed (engine.retire(), error),
                    task::Poll::Pending | task::Poll::Ready(Ok(())) => {
                        return boot::Poll::Pending(Self::Commit(engine, transaction));
                    }
                }
            }
        };
        while let Inventory::Populated = statements.retire_one() {
            if budget.try_continue().is_none() {
                return boot::Poll::Pending(Self::Failing(statements, error));
            }
        }
        // The empty prefix has already finished its native finalization.
        mem::forget(statements);
        boot::Poll::Ready(Err(error))
    }
}

impl<'connection, I: catalogs::Catalog> Prepare<'connection, I> {
    fn insert(
        &mut self,
        guard: &guard::Guard<'connection, open::Open>,
    ) -> result::Result<bool, sys::Failure> {
        let index = self.statements.len();
        // Native authorization runs during preparation; transaction authority
        // belongs only to these fixed controls, never to catalog SQL.
        let stmt = if let Some(sql) = control::SQL.get(index) {
            let _grant = guard.work().meter.grant();
            self.persistent(guard, sql, 0, 0)?
        } else {
            // SAFETY: the branded storage has exactly the controls and I's entries;
            // this preparation still owns its next vacant position.
            let meta = unsafe { I::STATEMENTS.get_unchecked(index - control::SQL.len()) };
            self.persistent(guard, meta.sql, meta.parameters, meta.columns)?
        };
        let bytes = stmt.prepared.bytes();
        let required = self.used + bytes;
        let limit = self.capacity.get();
        if required > limit {
            return Err(crate::Error::StatementBytes {
                required,
                available: limit,
            }
            .into());
        }
        // SAFETY: pending preparation retains its bounded initialized prefix and
        // the next empty slot; completion consumes it before another insertion.
        unsafe { self.statements.insert(index, stmt) };
        self.used = required;
        Ok(index + 1 == control::SQL.len() + I::STATEMENTS.len())
    }

    fn persistent(
        &self,
        guard: &guard::Guard<'connection, open::Open>,
        sql: &str,
        params: usize,
        columns: usize,
    ) -> result::Result<Temporary<'connection>, sys::Failure> {
        let prepared = Prepared::new::<{ libsqlite3_sys::SQLITE_PREPARE_PERSISTENT }>(
            self.connection,
            guard.work(),
            sql,
            params,
            columns,
        );
        let work = guard.charge();
        work.output(prepared.map_err(|error| error.charged(work))?)
    }
}

pub(crate) fn bytes(items: usize) -> Option<usize> {
    let slots = items.checked_mul(mem::size_of::<Prepared<'_>>())?;
    slots
        .checked_add(mem::size_of::<usize>())?
        .checked_next_multiple_of(crate::runtime::raw::Span::ALIGNMENT)
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Engine<'static, catalogs::Empty>>() == 3 * word);
    assert!(mem::size_of::<Prepare<'static, catalogs::Empty>>() == 5 * word);
    assert!(mem::size_of::<Retirement<'static>>() == 2 * word);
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
        let (stmt, tail) = sql.prepare(db, FLAGS)?;
        let mut pending = Temporary {
            prepared: Self {
                statement: stmt,
                parameters: 0,
                columns: 0,
                connection: marker::PhantomData,
            },
            work,
        };
        tail.check()?;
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
    pub(crate) fn step<A: Access>(
        &mut self,
        access: &A,
        txn: exec::Tx<'_>,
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

    pub(in crate::engine::api) fn reset<A: Access>(
        &mut self,
        access: &A,
        txn: exec::Tx<'_>,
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
