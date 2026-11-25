use crate::api::{stmt, work};
use crate::retry::lease;
use crate::runtime::slot::{Owner, lease::Lease};
use crate::sys;
use crate::{catalogs, config, runtime};
use o3::mem::lease::Open;
use work::guard::{self, open};

pub(crate) struct Call<'slot> {
    pub(crate) guard: guard::Guard<'slot, open::Open>,
    pub(super) connection: &'slot sys::Connection,
}

impl Call<'_> {
    pub(crate) const fn inner(&self) -> &sys::Connection {
        self.connection
    }
}

pub(crate) struct Opening<'slot, 'd, I: catalogs::Catalog> {
    pub(crate) call: Call<'slot>,
    pub(super) statements: &'slot mut stmt::Storage<I>,
    pub(super) arena: &'slot mut runtime::raw::Span,
    pub(super) lookaside: &'slot mut runtime::raw::Span,
    pub(super) lookaside_layout: crate::memory::Lookaside,
    pub(super) lease: Lease<'slot, 'd, I, Open>,
}

impl<'slot, 'd, I: catalogs::Catalog> Opening<'slot, 'd, I> {
    pub(crate) fn config(&self) -> &'slot config::Config {
        self.lease.config()
    }

    pub(crate) fn retry(&mut self) -> (&guard::Guard<'slot, open::Open>, lease::Open<'_, 'd>) {
        (&self.call.guard, self.lease.open())
    }

    pub(crate) fn authorize<const SCHEMA: bool>(&self) {
        self.call.guard.work().authorizer::<SCHEMA>(self.call.connection)
    }

    pub(crate) fn parameters(&self) {
        self.call.connection.limit(
            libsqlite3_sys::SQLITE_LIMIT_VARIABLE_NUMBER,
            self.config().param_limit(),
        );
    }

    pub(crate) fn schema(&self) -> crate::open::Schema<'_> {
        crate::open::Schema::new(self.call.connection, &self.call.guard, self.config())
    }

    pub(crate) fn install(&mut self) -> Result<(), sys::Failure> {
        self.call.connection
            .lookaside(self.lookaside.as_mut_ptr(), self.lookaside_layout)
    }

    pub(crate) fn limit(&self, category: i32, value: i32) -> i32 {
        self.call.connection.limit(category, value)
    }

    pub(crate) fn prepare<T: Copy + Into<crate::open::schema::Transaction>>(
        self,
    ) -> (stmt::Catalog<'slot, I, T>, Owner<'slot, 'd, I>) {
        let config = self.config();
        let db = self.call.connection;
        (
            // SAFETY: the one-time Local grant retains this catalog's empty
            // storage and its original live connection through the lease.
            unsafe {
                stmt::Catalog::new(db, self.statements, self.call.guard.work(), config.stmt_bytes())
            },
            Owner {
                arena: self.arena,
                guard: self.call.guard,
                lease: self.lease,
            },
        )
    }
}

const _: () = assert!(size_of::<Call<'static>>() == 2 * size_of::<usize>());
