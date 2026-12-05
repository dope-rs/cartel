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
        session::{self, Session},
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
pub enum Failure {
    Boot(drive::Error),
    Install(open::Error),
}

#[derive(Debug)]
pub enum Cause<R> {
    Start(Failure),
    Session(session::Error<R>),
    Cleanup {
        output: Result<Result<R, session::Error<R>>, Failure>,
        first: cartel_sqlite::Error,
        second: Option<cartel_sqlite::Error>,
    },
}

type Output<R> = Result<R, Cause<R>>;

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
}

impl<'sql> Plan<'sql, Db> {
    pub fn try_schema(runtime: runtime::Runtime) -> Result<Self, Error> {
        let memory = schema::MEMORY.ok_or(Error::Lookaside)?;
        Self::try_memory(runtime, COMMANDS, schema::LIMITS, memory)
    }
}

impl<'sql, I: Catalog> Plan<'sql, I> {
    pub fn try_file(
        runtime: runtime::Runtime,
        path: &path::Path,
        limits: Limits,
        memory: impl Into<Option<Memory>>,
    ) -> Result<Self, Error> {
        let db = OpenOptions::new()
            .open(runtime, path)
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
            .map_err(Error::Client)?
            .commands(commands)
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

    pub fn try_run<F, R>(
        self,
        op: F,
        finish: impl for<'error> FnOnce(
            Result<Output<Result<R, Error>>, creation::Cause<'error, &'error runtime::Error>>,
        ) -> Output<Result<R, Error>>,
    ) -> Output<Result<R, Error>>
    where
        F: for<'app, 'owner, 'local, 'd> FnOnce(
            &mut session::App<'app, 'owner, 'd, Installed<'local, 'd, I>, Shutdown>,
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
            finish,
        )
    }

    pub fn try_app<F, R, Report: event::Report<Event = super::Reported>>(
        self,
        op: F,
        report: &mut Report,
        finish: impl for<'error> FnOnce(
            Result<Output<R>, creation::Cause<'error, &'error runtime::Error>>,
        ) -> Output<R>,
    ) -> Output<R>
    where
        F: for<'app, 'owner, 'local, 'd> FnOnce(
            &mut session::App<'app, 'owner, 'd, Installed<'local, 'd, I>, Report>,
        ) -> R,
    {
        ().run(
            self.layout,
            self.storage,
            op,
            report,
            |op, storage, core| {
                let mut cleanup = open::Completion::new();
                let output = match core.drive(storage.pinned().install(&mut cleanup)) {
                    Ok(Ok(live)) => Ok(Session::run(core, live, op)),
                    Ok(Err(error)) => Err(Failure::Install(error)),
                    Err(error) => Err(Failure::Boot(error)),
                };
                match (output, cleanup.take()) {
                    (output, Err((first, second))) => Err(Cause::Cleanup {
                        output,
                        first,
                        second,
                    }),
                    (Ok(Ok(output)), Ok(())) => Ok(output),
                    (Ok(Err(error)), Ok(())) => Err(Cause::Session(error)),
                    (Err(error), Ok(())) => Err(Cause::Start(error)),
                }
            },
            finish,
        )
    }

    pub fn try_install(
        self,
        finish: impl for<'error> FnOnce(
            Result<Output<()>, creation::Cause<'error, &'error runtime::Error>>,
        ) -> Output<()>,
    ) -> Output<()> {
        self.try_app(|_| (), &mut Shutdown, finish)
    }

    pub fn try_count<const SLOT: usize>(
        self,
        stmt: Statement<I, SLOT>,
        finish: impl for<'error> FnOnce(
            Result<Output<Result<i64, Error>>, creation::Cause<'error, &'error runtime::Error>>,
        ) -> Output<Result<i64, Error>>,
    ) -> Output<Result<i64, Error>> {
        self.try_run(
            move |driver, mut conn| {
                let (mut native, _) = conn.split();
                fibers::TEST.try_run(driver, stmt.run::<Value<i64>, _>(&mut native, (), ()))
            },
            finish,
        )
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
