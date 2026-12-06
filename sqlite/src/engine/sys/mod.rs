use crate::api::work;
use std::mem;

pub use action::Action;
pub use code::Code;
pub(crate) use fault::{Failure, Fault};
pub(crate) use ffi::{Binder, Connection, Ending, Filename, Statement};
pub use sql::Schema;
pub(crate) use sql::{Commands, Sql};
pub(crate) use tx::Tx;

mod action;
mod code;
mod fault;
mod ffi;
mod sql;
mod tx;

pub(crate) enum Step {
    Row,
    Done,
}

impl TryFrom<i32> for Step {
    type Error = Code;

    fn try_from(code: i32) -> Result<Self, Code> {
        match code {
            libsqlite3_sys::SQLITE_ROW => Ok(Self::Row),
            libsqlite3_sys::SQLITE_DONE => Ok(Self::Done),
            code => Err(Code::new(code)),
        }
    }
}

/// The exact error returned while consuming one native statement.
#[must_use]
#[repr(transparent)]
pub(crate) struct Finalized(Fault);

impl Finalized {
    pub(crate) fn into_error(self) -> crate::Error {
        self.0.error()
    }
}

fn failed(work: &work::Work, error: Failure, cleanup: Option<Finalized>) -> Failure {
    let work = work.charge();
    if let Some(fault) = cleanup
        && !fault.0.is_repeated(&error)
    {
        work.health.finalized(fault);
    }
    error.charged(work.charge())
}

pub(in crate::engine) fn reject(
    work: &work::Work,
    stmt: ffi::Statement<'_>,
    error: Failure,
) -> Failure {
    failed(work, error, stmt.finalize())
}

pub(in crate::engine) fn finish(
    work: &work::Work,
    stmt: ffi::Statement<'_>,
) -> Result<(), Failure> {
    match stmt.finalize() {
        None => {
            work.charge();
            work.charge().output(())
        }
        Some(Finalized(fault)) => Err(failed(work, Failure::Native(fault), None)),
    }
}

fn end<T>(
    work: &work::Work,
    stmt: ffi::Statement<'_>,
    row: Result<T, Failure>,
) -> Result<T, Failure> {
    match row {
        Ok(value) => complete::<true>(work, stmt).map(|()| value),
        Err(error) => Err(reject(work, stmt, error)),
    }
}

pub(in crate::engine) fn complete<const ROW: bool>(
    work: &work::Work,
    mut stmt: ffi::Statement<'_>,
) -> Result<(), Failure> {
    match stmt.step() {
        Ok(Step::Done) => finish(work, stmt),
        Ok(Step::Row) => {
            let expected = usize::from(ROW);
            let error = crate::Error::UnexpectedRows {
                expected,
                minimum: expected + 1,
            };
            Err(reject(work, stmt, error.into()))
        }
        Err(code) => Err(reject(work, stmt, Fault::new(Action::Step, code).into())),
    }
}

const _: () = {
    assert!(mem::size_of::<usize>() <= mem::size_of::<u64>());
    assert!(mem::size_of::<Finalized>() == mem::size_of::<Fault>());
    assert!(mem::size_of::<Option<Finalized>>() == mem::size_of::<Option<Fault>>());
};
