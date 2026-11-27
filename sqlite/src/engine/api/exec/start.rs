use crate::{api, catalogs, retry};
use api::{exec, stmt, work::cleanup};
use dope_fiber::context;
use std::{mem, pin, result, task};

pub(crate) struct Start<'query, 'd, I: catalogs::Catalog, const N: usize> {
    pub(super) statements: &'query mut stmt::Storage<I>,
    pub(super) retry: retry::raw::Loan<'query, 'd>,
    pub(super) txn: exec::Tx<'query, N>,
}

impl<'query, 'd, I: catalogs::Catalog, const N: usize> Start<'query, 'd, I, N> {
    pub(crate) const fn new(
        statements: &'query mut stmt::Storage<I>,
        retry: retry::raw::Loan<'query, 'd>,
        txn: exec::Tx<'query, N>,
    ) -> Self {
        Self {
            statements,
            retry,
            txn,
        }
    }
}

pub(super) fn poll<I: catalogs::Catalog>(
    statements: &mut stmt::Storage<I>,
    retry: &retry::raw::Loan<'_, '_>,
    context: pin::Pin<&mut context::Context<'_, '_>>,
) -> task::Poll<result::Result<(), crate::Error>> {
    let work = retry.work();
    if matches!(work.pending.status(), cleanup::Status::Pending) {
        cleanup::Run::new(statements.controls(), work, retry.config().work.cleanup).poll(context)
    } else {
        task::Poll::Ready(Ok(()))
    }
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(
        mem::size_of::<Start<'static, 'static, catalogs::Empty, 0>>() == 2 * word
            && mem::size_of::<Start<'static, 'static, catalogs::Empty, 1>>() == 3 * word
    );
};
