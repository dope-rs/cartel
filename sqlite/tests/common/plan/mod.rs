use crate::common::AssertReclaimed;
use cartel_sqlite::{Catalog, Connection, Installed, Limits, Memory, Statement};
use cartel_sqlite::{database, open, runtime};
use dope_core::driver::settings::{self, claim, demands::slots, errors};
use dope_core::executor::{boot, drive, session};
use dope_manifold::timing::Throughput;
use dope_test::fibers;
use std::fmt;

pub mod late;

#[derive(Debug)]
pub enum Error {
    Progress,
    Runtime(runtime::Error),
    Plan(database::Error),
    Claim(errors::Claim),
    Client(cartel_sqlite::Error),
    Call(cartel_sqlite::Error),
    Run(fibers::Run),
}

#[derive(Debug)]
pub enum Failure {
    Boot(drive::Error),
    Install(open::Error),
}

#[derive(Debug)]
pub enum Cause<R> {
    Session(session::Error<R>),
    Cleanup {
        output: Result<Result<R, session::Error<R>>, Failure>,
        first: cartel_sqlite::Error,
        second: Option<cartel_sqlite::Error>,
    },
}

type Output<R> = Result<Result<R, Failure>, Cause<R>>;

pub struct Plan<'sql, I: Catalog> {
    storage: runtime::Layout<'sql, I>,
    layout: settings::Config,
}

pub struct Polls<'a, R> {
    pub root: R,
    pub count: &'a mut usize,
}

impl<'d, R: boot::Root<'d>> boot::Root<'d> for Polls<'_, R> {
    type Output = R::Output;

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        *self.count += 1;
        match self.root.poll(context) {
            boot::Poll::Pending(root) => boot::Poll::Pending(Self {
                root,
                count: self.count,
            }),
            boot::Poll::Ready(output) => boot::Poll::Ready(output),
        }
    }

    fn cancel(self) {
        self.root.cancel();
    }
}

impl<'sql, I: Catalog> Plan<'sql, I> {
    pub fn try_new(
        db: database::Target<'sql>,
        limits: Limits,
        memory: Memory,
    ) -> Result<Self, Error> {
        let layout = settings::Config::for_profile::<Throughput>();
        Self::prepare(db, limits, memory, layout)
    }

    pub fn try_with(
        db: database::Target<'sql>,
        limits: Limits,
        memory: Memory,
        cap: slots::Slots,
    ) -> Result<Self, Error> {
        use settings::demands::Schedule;

        let base = settings::Config::for_profile::<Throughput>();
        let clock = settings::Schedule::fixed::<0, 0>()
            .resolve(Schedule::new(base.schedule().ready(), cap));
        let layout = base.set_schedule(clock);
        Self::prepare(db, limits, memory, layout)
    }

    pub const fn layout(&self) -> settings::Config {
        self.layout
    }

    pub fn try_run<F, R: fmt::Debug>(self, op: F) -> Result<Result<R, Error>, Failure>
    where
        F: for<'app, 'owner, 'local, 'd> FnOnce(
            &mut session::App<'app, 'owner, 'd, Installed<'local, 'd, I>, AssertReclaimed>,
            Connection<'app, 'local, 'd, I>,
        ) -> Result<
            Result<R, cartel_sqlite::Error>,
            fibers::Run,
        >,
    {
        self.try_app(
            move |app| {
                let conn = app.root_client().map_err(Error::Client)?;
                op(app, conn).map_err(Error::Run)?.map_err(Error::Call)
            },
            &mut AssertReclaimed,
        )
        .expect("SQLite scope")
    }

    pub fn try_app<F, R, Report: dope_core::io::Report>(
        self,
        op: F,
        report: &mut Report,
    ) -> Output<R>
    where
        F: for<'app, 'owner, 'local, 'd> FnOnce(
            &mut session::App<'app, 'owner, 'd, Installed<'local, 'd, I>, Report>,
        ) -> R,
    {
        dope_test::run_with(
            self.layout,
            self.storage,
            op,
            report,
            |op, storage, core| {
                let mut cleanup = open::Completion::new();
                let output = match core.drive(storage.pinned().install(&mut cleanup)) {
                    Ok(Ok(live)) => Ok(core.with_app(live, op)),
                    Ok(Err(error)) => Err(Failure::Install(error)),
                    Err(error) => Err(Failure::Boot(error)),
                };
                match (output, cleanup.take()) {
                    (output, Err((first, second))) => Err(Cause::Cleanup {
                        output,
                        first,
                        second,
                    }),
                    (Ok(Ok(output)), Ok(())) => Ok(Ok(output)),
                    (Ok(Err(error)), Ok(())) => Err(Cause::Session(error)),
                    (Err(error), Ok(())) => Ok(Err(error)),
                }
            },
        )
    }

    pub fn try_install(self) -> Result<(), Failure> {
        self.try_app(|_| (), &mut AssertReclaimed)
            .expect("SQLite scope")
    }

    pub fn try_count<const SLOT: usize>(
        self,
        stmt: Statement<I, SLOT>,
    ) -> Result<Result<i64, Error>, Failure> {
        self.try_run(move |driver, mut conn| {
            let (mut native, _) = conn.split();
            fibers::TEST.try_run(driver, stmt.value::<i64, _>(&mut native, ()))
        })
    }

    fn prepare(
        db: database::Target<'sql>,
        limits: Limits,
        memory: Memory,
        layout: settings::Config,
    ) -> Result<Self, Error> {
        let storage = db.plan::<I>(limits, memory).map_err(Error::Plan)?;
        let layout = claim::Needs::from_tree(&storage)
            .and_then(|needs| needs.apply_to(layout))
            .map_err(Error::Claim)?;
        Ok(Self { storage, layout })
    }
}
