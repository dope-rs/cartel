use crate::api::work;
use std::mem;

pub use action::Action;
pub use code::Code;
pub(crate) use fault::{Failure, Fault};
pub use ffi::Binder;
pub(crate) use ffi::{Connection, Ending, Filename, Statement};
pub use sql::Schema;
pub(crate) use sql::{Commands, Control, Sql};

mod action;
mod code;
mod fault;
mod ffi;
mod sql;

pub(crate) enum Step {
    Row,
    Done,
}

impl TryFrom<i32> for Step {
    type Error = Fault;

    fn try_from(code: i32) -> Result<Self, Fault> {
        match code {
            libsqlite3_sys::SQLITE_ROW => Ok(Self::Row),
            libsqlite3_sys::SQLITE_DONE => Ok(Self::Done),
            code => Err(Fault::new(Action::Step, Code::new(code))),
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

pub(in crate::engine) fn finish<T>(
    work: &work::Work,
    stmt: ffi::Statement<'_>,
    result: Result<T, Failure>,
) -> Result<T, Failure> {
    let end = stmt.finalize();
    let work = work.charge::<2>();
    work.output(Failure::settle(work, result, end)?)
}

pub(in crate::engine) fn complete<const ROW: bool, T>(
    work: &work::Work,
    mut stmt: ffi::Statement<'_>,
    result: Result<T, Failure>,
) -> Result<T, Failure> {
    let result = result.and_then(|value| match Step::try_from(stmt.step())? {
        Step::Done => Ok(value),
        Step::Row => {
            let expected = usize::from(ROW);
            Err(crate::Error::UnexpectedRows {
                expected,
                minimum: expected + 1,
            }
            .into())
        }
    });
    finish(work, stmt, result)
}

const _: () = {
    assert!(mem::size_of::<usize>() <= mem::size_of::<u64>());
    assert!(mem::size_of::<Finalized>() == mem::size_of::<Fault>());
    assert!(mem::size_of::<Option<Finalized>>() == mem::size_of::<Option<Fault>>());
};
