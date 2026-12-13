use crate::{
    Error, Fiber,
    api::{
        exec::{self, active},
        stmt::control::{Control, Program},
        work::{self, Debt, Permission},
    },
    catalogs::Catalog,
    conn::app,
    runtime::local,
    sys,
};
use dope_fiber::{
    fiber,
    task::{PollFn, context::Context},
};
use o3::alloc::array;
use std::task;

#[doc(hidden)]
pub struct Sql<'s, 'd, I: Catalog, const N: usize> {
    pub(in crate::engine) source: &'s array::raw::Partition<local::Fields<'d, I>, app::Retired>,
    pub(in crate::engine) tx: exec::Tx<'s, N>,
}

/// The work scope and retry slot of one admitted transaction start.
struct Lease<'s, 'd, I: Catalog>(Option<work::Claim<'s, 'd, I>>);

impl<'s, 'd, I: Catalog, const N: usize> Sql<'s, 'd, I, N> {
    pub(in crate::engine) fn admit<C: Program<I>>(&self) -> Result<work::Claim<'s, 'd, I>, Error> {
        let source = self.source;
        let work = &source.work;
        if let Debt::Owed(point) = work.debt.get() {
            app::cleanup(source, point)?;
        }
        if !C::CONTROL {
            self.tx.check()?;
        }
        work.health.check()?;
        work::Claim::admit(source, source.config.work.call.progress)
    }

    pub(in crate::engine) fn command(&self, op: sys::Control) -> Result<(), Error> {
        self.tx.check()?;
        let claim = self.admit::<Control<0>>()?;
        let source = self.source;
        let work = &source.work;
        let result = app::db(source).and_then(|db| {
            db.control(work, op).map_err(|error| {
                if let sys::Failure::Native(fault) = &error {
                    let active = db.is_active();
                    if fault.is_submitted() || !active {
                        self.tx.abort(*fault);
                        if active {
                            work.rollback();
                        }
                    }
                }
                error.finish()
            })
        });
        claim.end();
        result
    }

    pub(in crate::engine) fn begin(
        self,
        sql: sys::Sql<'_>,
    ) -> impl Fiber<'d, Output = Result<(), Error>> {
        fiber!('d => async move {
            let _lease = Lease(Some(self.admit::<Control<0>>()?));
            let source = self.source;
            let db = app::db(source)?;
            let _grant = source.work.grant(Permission::Control);
            let mut prepaid = false;
            PollFn::new(move |context| {
                let result = task::ready!(Self::submit(source, &db, sql, &mut prepaid, context));
                if result.is_err() && db.is_active() {
                    source.work.rollback();
                }
                task::Poll::Ready(result)
            }).await
        })
    }

    /// Each busy attempt finalizes its VM, so a suspended start retains no native statement.
    fn submit(
        source: &local::Fields<'d, I>,
        db: &sys::Connection,
        sql: sys::Sql<'_>,
        prepaid: &mut bool,
        context: &mut Context<'_, 'd>,
    ) -> task::Poll<Result<(), Error>> {
        let work = &source.work;
        let retry = &source.retry;
        if retry.is_pending() {
            work.health.check()?;
            let (now, wake) = active::sample(context);
            task::ready!(retry.poll(now, wake))?;
        }
        let attempt = (|| {
            let prepared = if *prepaid {
                db.transient::<false>(work, sql)
            } else {
                db.transient::<true>(work, sql)
            };
            let mut stmt = prepared.map_err(|error| match error {
                sys::Failure::Native(fault) if fault.is_busy() && db.is_active() => {
                    fault.error().into()
                }
                error => error,
            })?;
            *prepaid = true;
            let step = sys::Step::try_from(stmt.step());
            let busy = matches!(step, Err(fault)
                if fault.is_busy()
                    && work.has_budget()
                    && !db.is_active()
                    && fault
                        .rewind(&mut stmt)
                        .inspect_err(|reset| work.health.defer(reset.charged(work).error()))
                        .is_ok());
            let step = step.map(drop).map_err(sys::Failure::from);
            let result = sys::Failure::settle(work, step, stmt.finalize());
            if busy {
                result
            } else {
                result.map_err(|error| error.finish().into())
            }
        })();
        match attempt {
            Err(sys::Failure::Native(fault)) if fault.is_busy() && work.has_budget() => {
                let (now, wake) = active::sample(context);
                retry.defer(&source.config.work.call.contention, now, fault, wake)?;
                task::Poll::Pending
            }
            result => task::Poll::Ready(result.map_err(|error| error.charged(work).finish())),
        }
    }
}

impl<I: Catalog> Drop for Lease<'_, '_, I> {
    fn drop(&mut self) {
        if let Some(claim) = self.0.take() {
            claim.finish();
        }
    }
}
