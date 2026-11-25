use crate::api::{exec, stmt, work::guard::Guard};

pub(crate) enum Call {}

impl Guard<'_, Call> {
    /// Consumes the sole healthy call authority while retaining its meter cleanup.
    pub(crate) fn reject<A: stmt::access::Access>(
        self,
        statement: &mut stmt::Prepared<'_>,
        transaction: exec::Tx<'_>,
        access: &A,
    ) {
        if let Err(fault) = statement.reset(access, transaction, self.work) {
            self.work.health.defer(fault.charged(self.work).error());
        }
    }
}
