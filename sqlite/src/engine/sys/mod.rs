use crate::api::work;
use o3::buffer::storage::text::{Suffix, Terminated};
use std::{mem, path};

pub use action::Action;
pub use code::Code;
pub(crate) use fault::{Failure, Fault};
pub use sealed::Binder;
pub(crate) use sealed::{Connection, Database, Ending, Lease, Row, Statement};
pub use sql::Schema;
pub(crate) use sql::{Commands, Control, Sql};

mod action;
mod code;
mod fault;
mod sealed;
mod sql;

pub(crate) struct Filename(pub(in crate::engine) Box<std::ffi::CStr>);

impl Filename {
    pub(crate) fn new(path: &path::Path, capacity: usize) -> Result<Self, crate::Error> {
        let bytes = path.as_os_str().as_encoded_bytes();
        if bytes.len() > capacity {
            return Err(crate::Error::PathBytes {
                actual: bytes.len(),
                capacity,
            });
        }
        let name = Terminated::try_part(bytes).map_err(crate::Error::PathNul)?;
        let Ok(empty) = Suffix::try_new(&[]) else {
            unreachable!("suffix")
        };
        let name = Terminated::try_copy(name, empty).map_err(crate::Error::Allocation)?;
        Ok(Self(name.into_boxed()))
    }
}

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
    stmt: Statement<&Connection>,
    result: Result<T, Failure>,
) -> Result<T, Failure> {
    let end = stmt.finalize();
    let work = work.charge::<2>();
    work.output(Failure::settle(work, result, end)?)
}

pub(in crate::engine) fn complete<const ROW: bool, T>(
    work: &work::Work,
    mut stmt: Statement<&Connection>,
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
