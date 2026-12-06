use crate::common::catalog::{STABLE_COMMANDS, Stable};
use crate::common::database::{COMMANDS, Db};
use crate::common::{Shutdown, schema};
use cartel_sqlite::{
    Catalog, Connection, Installed, Limits, Memory, OpenOptions, Statement, Value,
};
use cartel_sqlite::{database, open, runtime};
use dope_core::{
    dope_sys::io::reactor::event,
    driver::{
        life::creation,
        settings::{self, claim, demands::slots, errors},
    },
    executor::{
        Build as _, boot, drive,
        session::{self, PROPAGATE},
    },
};
use dope_manifold::timing::Throughput;
use dope_test::fibers;
use std::{path, ptr};

pub mod late;

#[derive(Debug)]
pub enum Error {
    Lookaside,
    Runtime(runtime::Error),
    Plan(database::Error),
    Claim(errors::Claim),
    Client(cartel_sqlite::Error),
    Call(cartel_sqlite::Error),
    Run(fibers::Run),
}

#[derive(Debug)]
pub enum Failure<R = ()> {
    Boot(drive::Error),
    Install(open::Error),
    Session(Box<session::Error<R>>),
    Completion(open::Failure),
    Driver(String),
}

type Run<R> = Result<R, Failure<R>>;
type Observed<'a, R> =
    Result<(Run<R>, Result<(), open::Failure>), creation::Cause<'a, &'a runtime::Error>>;
type App<'app, 'env, 'local, 'd, I, Report> =
    session::App<'app, 'env, 'd, Installed<'local, 'd, I>, Report>;

pub struct Plan<'sql, I: Catalog> {
    storage: runtime::Layout<'sql, I>,
    layout: settings::Config,
}

pub struct Polls<'a, R> {
    pub root: R,
    pub count: &'a mut usize,
}

pub struct Cancel<R>(pub R);

impl<'d, R: boot::Root<'d>> boot::Root<'d> for Cancel<R> {
    type Output = bool;

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, bool> {
        boot::Poll::Ready(matches!(self.0.poll(context), boot::Poll::Pending(_)))
    }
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
}

impl Plan<'_, Db> {
    pub fn try_schema(runtime: runtime::Runtime) -> Result<Self, Error> {
        let memory = schema::MEMORY.ok_or(Error::Lookaside)?;
        Self::try_memory(runtime, COMMANDS, schema::LIMITS, memory)
    }
}

impl<'sql, I: Catalog> Plan<'sql, I> {
    pub fn try_file(
        runtime: runtime::Runtime,
        path: &path::Path,
        commands: &'sql [&'sql str],
        limits: Limits,
        memory: impl Into<Option<Memory>>,
    ) -> Result<Self, Error> {
        let db = OpenOptions::new()
            .open(runtime, path)
            .and_then(|db| db.commands(commands))
            .map_err(Error::Client)?;
        Self::try_new(db, limits, memory)
    }

    pub fn try_memory(
        runtime: runtime::Runtime,
        commands: &'sql [&'sql str],
        limits: Limits,
        memory: impl Into<Option<Memory>>,
    ) -> Result<Self, Error> {
        let db = OpenOptions::new()
            .open_memory(runtime)
            .and_then(|db| db.commands(commands))
            .map_err(Error::Client)?;
        Self::try_new(db, limits, memory)
    }

    pub fn into_parts(self) -> (runtime::Layout<'sql, I>, settings::Config) {
        (self.storage, self.layout)
    }

    pub fn try_new(
        db: database::Target<'sql>,
        limits: Limits,
        memory: impl Into<Option<Memory>>,
    ) -> Result<Self, Error> {
        let layout = settings::Config::for_profile::<Throughput>();
        Self::prepare(db, limits, memory, layout)
    }

    pub fn try_with(
        db: database::Target<'sql>,
        limits: Limits,
        memory: impl Into<Option<Memory>>,
        cap: slots::Slots,
    ) -> Result<Self, Error> {
        use settings::Schedule;

        let base = settings::Config::for_profile::<Throughput>();
        let clock = settings::Schedule::fixed::<0, 0>()
            .resolve(Schedule::new(base.schedule().ready(), cap));
        let layout = base.set_schedule(clock);
        Self::prepare(db, limits, memory, layout)
    }

    pub const fn layout(&self) -> settings::Config {
        self.layout
    }

    pub fn try_run<F, R>(self, op: F) -> Run<Result<R, Error>>
    where
        F: for<'app, 'owner, 'local, 'd> FnOnce(
            &mut App<'app, 'owner, 'local, 'd, I, Shutdown>,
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
            &mut Shutdown,
        )
    }

    pub fn try_app<F, R, Report: event::Report<Event = super::Reported>>(
        self,
        op: F,
        report: &mut Report,
    ) -> Run<R>
    where
        F: for<'app, 'owner, 'local, 'd> FnOnce(&mut App<'app, 'owner, 'local, 'd, I, Report>) -> R,
    {
        self.observe(op, report, |outcome| {
            let (output, cleanup) =
                outcome.map_err(|cause| Failure::Driver(format!("{cause:?}")))?;
            cleanup.map_err(Failure::Completion)?;
            output
        })
    }

    pub fn observe<F, R, Report: event::Report<Event = super::Reported>, T>(
        self,
        op: F,
        report: &mut Report,
        finish: impl for<'a> FnOnce(Observed<'a, R>) -> T,
    ) -> T
    where
        F: for<'app, 'owner, 'local, 'd> FnOnce(&mut App<'app, 'owner, 'local, 'd, I, Report>) -> R,
    {
        ().run(
            self.layout,
            self.storage,
            op,
            report,
            |op, storage, core| {
                let mut cleanup = open::Completion::new();
                let output = match core.drive(storage.pinned().install(&mut cleanup)) {
                    Ok(Ok(live)) => PROPAGATE
                        .run(core, live, op)
                        .map_err(|error| Failure::Session(Box::new(error))),
                    Ok(Err(error)) => Err(Failure::Install(error)),
                    Err(error) => Err(Failure::Boot(error)),
                };
                (output, cleanup.take())
            },
            finish,
        )
    }

    pub fn try_install(self) -> Run<()> {
        self.try_app(|_| (), &mut Shutdown)
    }

    pub fn try_count<const SLOT: usize>(self, stmt: Statement<I, SLOT>) -> Run<Result<i64, Error>> {
        self.try_run(move |driver, mut conn| {
            let (mut native, _) = conn.split();
            fibers::TEST.try_run(driver, stmt.run::<Value<i64>, _>(&mut native, (), ()))
        })
    }

    fn prepare(
        db: database::Target<'sql>,
        limits: Limits,
        memory: impl Into<Option<Memory>>,
        layout: settings::Config,
    ) -> Result<Self, Error> {
        let storage = db
            .plan::<I>(limits, memory.into().ok_or(Error::Lookaside)?)
            .map_err(Error::Plan)?;
        let layout = claim::Needs::from_tree(&storage)
            .and_then(|needs| needs.apply_to(layout))
            .map_err(Error::Claim)?;
        Ok(Self { storage, layout })
    }
}

impl Plan<'_, Stable> {
    /// # Safety
    /// SQLite must have no installed Cartel runtime and no concurrent callers.
    pub unsafe fn initialize(
        path: &path::Path,
        before: &[&str],
        after: &[&str],
    ) -> Result<(), std::ffi::NulError> {
        let path = std::ffi::CString::new(path.as_os_str().as_encoded_bytes())?;
        let mut db = ptr::null_mut();
        assert_eq!(
            unsafe { libsqlite3_sys::sqlite3_open(path.as_ptr(), &mut db) },
            libsqlite3_sys::SQLITE_OK
        );
        for sql in before.iter().chain(STABLE_COMMANDS).chain(after) {
            let sql = std::ffi::CString::new(*sql)?;
            assert_eq!(
                unsafe {
                    libsqlite3_sys::sqlite3_exec(
                        db,
                        sql.as_ptr(),
                        None,
                        ptr::null_mut(),
                        ptr::null_mut(),
                    )
                },
                libsqlite3_sys::SQLITE_OK
            );
        }
        assert_eq!(
            unsafe { libsqlite3_sys::sqlite3_close(db) },
            libsqlite3_sys::SQLITE_OK
        );
        assert_eq!(
            unsafe { libsqlite3_sys::sqlite3_shutdown() },
            libsqlite3_sys::SQLITE_OK
        );
        Ok(())
    }
}
