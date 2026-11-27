mod open;

pub(crate) use open::Open;

use crate::api::tx;
use crate::{api, catalogs, runtime};
use api::{exec, stmt, work};
use dope_fiber::abi;
pub(crate) use runtime::slot::Session as State;
use std::{ops::ControlFlow, result};
use work::cleanup::Status;

impl<'local, 'd: 'local, I: catalogs::Catalog> State<'local, 'd, I> {
    pub(crate) fn progress(&self) -> ControlFlow<()> {
        match self.pending() {
            Status::Idle => ControlFlow::Continue(()),
            Status::Pending => ControlFlow::Break(()),
        }
    }

    pub(crate) fn shutdown(&self) {
        match self.pending() {
            Status::Idle => {}
            Status::Pending => self.rollback(),
        }
    }

    pub(crate) fn transaction<'database>(
        &'database mut self,
    ) -> impl abi::Fiber<
        'd,
        Output = result::Result<tx::Transaction<'database, 'local, 'd, I>, crate::Error>,
    > + use<'database, 'local, 'd, I> {
        dope_fiber::fiber!('d => async move {
            self.control(
                stmt::control::BEGIN,
                exec::Tx::<0>::NONE,
            )
            .await?;
            Ok(tx::Transaction::new(self))
        })
    }
}
