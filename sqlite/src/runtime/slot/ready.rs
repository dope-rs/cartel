use crate::api::{exec, stmt, work};
use crate::runtime::slot::lease;
use crate::{catalogs, config, retry, runtime, sys};
use dope_fiber::abi;
use std::result;
use stmt::{access::Access, target::Target};
use work::cleanup;

pub(crate) struct Session<'slot, 'd: 'slot, I: catalogs::Catalog = catalogs::Empty> {
    pub(crate) db: &'slot sys::Connection,
    pub(crate) statements: &'slot mut stmt::Storage<I>,
    pub(super) arena: &'slot mut runtime::raw::Span,
    pub(crate) lease: lease::Lease<'slot, 'd, I>,
}

impl<'slot, 'd: 'slot, I: catalogs::Catalog> Session<'slot, 'd, I> {
    pub(crate) fn query_in<'a, const N: usize>(
        &'a mut self,
        txn: exec::Tx<'a, N>,
    ) -> exec::Query<'a, 'd, I, N> {
        let start = exec::Start::new(self.statements, self.lease.call(), txn);
        exec::Query::new(start, self.arena)
    }

    pub(crate) fn control<'a, T: Target<I>, const N: usize>(
        &'a mut self,
        control: T,
        txn: exec::Tx<'a, N>,
    ) -> impl abi::Fiber<
        'd,
        Output = result::Result<<T::Access as Access>::Output<()>, crate::Error>,
    > + use<'a, 'slot, 'd, I, T, N> {
        let start = exec::Start::new(self.statements, self.lease.call(), txn);
        exec::Execute::new(start, control, (), exec::Command)
    }

    pub(crate) fn work(&self) -> &'slot work::Work {
        self.lease.work()
    }

    pub(crate) fn config(&self) -> &'slot config::Config {
        self.lease.config()
    }

    pub(crate) fn opening(&mut self) -> retry::raw::Loan<'_, 'd> {
        self.lease.open()
    }

    pub(crate) fn pending(&self) -> cleanup::Status {
        self.work().pending.status()
    }

    pub(crate) fn cleanup(&mut self) {
        cleanup::Run::new(
            self.statements.controls(),
            self.lease.work(),
            self.lease.config().work.cleanup,
        )
        .park();
    }

    pub(crate) fn rollback(&self) {
        self.work().pending.transaction();
    }

    pub(crate) fn tx(&self) -> sys::Tx {
        self.db.transaction()
    }

    pub(crate) fn inventory(&self) -> stmt::Inventory {
        self.statements.inventory()
    }

    pub(crate) fn retire_one(&mut self) -> stmt::Inventory {
        self.statements.retire_one(self.lease.work())
    }

    pub(crate) fn retire_all(&mut self) {
        self.statements.retire_all::<false>(self.lease.work());
    }

    pub(crate) fn force(&mut self) {
        self.work().reset();
        self.retire_all();
    }
}
