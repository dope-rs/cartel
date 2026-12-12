use crate::common::catalog::{ITEMS_TABLE, STABLE_COMMANDS, Stable};
use crate::common::database::COMMANDS;
use crate::common::{MEMORY, Shutdown, engine::contend, schema};
use cartel_sqlite::{
    Catalog, Connection, Installed, Limits, Memory, OpenOptions, Statement, Value,
};
use cartel_sqlite::{database, open, runtime};
use dope_core::{
    dope_sys::io::reactor::event,
    driver::{
        life::{Core, domain},
        settings::{self, demands::slots},
        storage::Loan,
    },
    executor::{Build as _, boot, session},
};
use dope_manifold::timing::Throughput;
use dope_test::{fibers, harness::support::file};
use std::{fmt, path, ptr};

pub mod late;

#[derive(Debug)]
pub enum Error {
    Directory(file::Error),
    Runtime(runtime::Error),
    Plan(database::Error),
    Create(String),
    Domain(domain::Cause<runtime::Error>, Result<(), open::Failure>),
    Completion(open::Failure),
    Client(cartel_sqlite::Error),
    Call(cartel_sqlite::Error),
    Run(fibers::Run),
}

impl From<runtime::Error> for Error {
    fn from(error: runtime::Error) -> Self {
        Self::Runtime(error)
    }
}

impl From<cartel_sqlite::Error> for Error {
    fn from(error: cartel_sqlite::Error) -> Self {
        Self::Client(error)
    }
}

type Run<R> = Result<R, open::RunError<R>>;
type App<'app, 'env, 'local, 'd, I, Report> =
    session::App<'app, 'env, 'd, Installed<'local, 'd, I>, Report>;

pub struct Plan<'sql, I: Catalog> {
    storage: runtime::Layout<'sql, I>,
    base: settings::Config,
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

impl<I: Catalog> Plan<'_, I> {
    pub fn try_schema(runtime: runtime::Runtime) -> Result<Self, Error> {
        Self::try_memory(runtime, COMMANDS, schema::LIMITS, schema::MEMORY)
    }
}

impl Plan<'_, contend::Db> {
    pub fn try_pair(
        runtime: runtime::Runtime,
        dir: &path::Path,
        limits: Limits,
        slots: slots::Slots,
    ) -> Result<[Self; 2], Error> {
        let path = dir.join("database.db");
        let plan = |commands| {
            let target = OpenOptions::new()
                .open(runtime, &path)?
                .commands(commands)?;
            Self::try_with(target, limits, MEMORY, slots)
        };
        Ok([plan(&[ITEMS_TABLE])?, plan(&[])?])
    }
}

impl<'sql, I: Catalog> Plan<'sql, I> {
    pub fn try_file(
        runtime: runtime::Runtime,
        path: &path::Path,
        commands: &'sql [&'sql str],
        limits: Limits,
        memory: Memory,
    ) -> Result<Self, Error> {
        let db = OpenOptions::new().open(runtime, path)?.commands(commands)?;
        Self::try_new(db, limits, memory)
    }

    pub fn try_memory(
        runtime: runtime::Runtime,
        commands: &'sql [&'sql str],
        limits: Limits,
        memory: Memory,
    ) -> Result<Self, Error> {
        let db = runtime.memory().commands(commands)?;
        Self::try_new(db, limits, memory)
    }

    pub fn into_parts(self) -> (runtime::Layout<'sql, I>, settings::Config) {
        let layout = self.layout();
        (self.storage, layout)
    }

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
        let base = settings::Config::for_profile::<Throughput>();
        let layout = base.set_schedule(settings::Schedule::new(base.schedule().ready(), cap));
        Self::prepare(db, limits, memory, layout)
    }

    pub const fn layout(&self) -> settings::Config {
        self.storage.config(self.base)
    }

    pub fn stored<R>(
        self,
        op: impl for<'d> FnOnce(
            Loan<'_, '_, 'd, runtime::Layout<'sql, I>>,
            &mut Core<'_, 'd, (), Shutdown>,
        ) -> R,
    ) -> Result<R, Error> {
        let mut place = domain::Place::default();
        let driver = ()
            .try_build(self.layout(), &mut place)
            .map_err(|error| Error::Create(format!("{:?}", error.kind())))?;
        driver
            .try_run(
                self.storage,
                op,
                |op, loan, core, _: &mut (), _| op(loan, core),
                &mut Shutdown,
            )
            .map_err(|error| Error::Domain(error.cause().map_storage(|op| op.cause), Ok(())))
    }

    #[track_caller]
    pub fn try_run<F, R: fmt::Debug>(self, reason: &str, op: F) -> Result<R, Error>
    where
        F: for<'app, 'owner, 'local, 'd> FnOnce(
            &mut App<'app, 'owner, 'local, 'd, I, Shutdown>,
            Connection<'app, 'local, 'd, I>,
        ) -> Result<
            Result<R, cartel_sqlite::Error>,
            fibers::Run,
        >,
    {
        let result = self.try_app(
            move |app| {
                let conn = app.root_client()?;
                op(app, conn).map_err(Error::Run)?.map_err(Error::Call)
            },
            &mut Shutdown,
        )?;
        assert!(result.is_ok(), "{reason}: {result:?}");
        let Ok(result) = result else {
            unreachable!("scope")
        };
        result
    }

    pub fn try_app<F, R, Report: event::Report<Event = super::Reported>>(
        self,
        op: F,
        report: &mut Report,
    ) -> Result<Run<R>, Error>
    where
        F: for<'app, 'owner, 'local, 'd> FnOnce(&mut App<'app, 'owner, 'local, 'd, I, Report>) -> R,
    {
        let (output, cleanup) = self.observe(op, report)?;
        cleanup.map_err(Error::Completion)?;
        Ok(output)
    }

    pub fn observe<F, R, Report: event::Report<Event = super::Reported>>(
        self,
        op: F,
        report: &mut Report,
    ) -> Result<(Run<R>, Result<(), open::Failure>), Error>
    where
        F: for<'app, 'owner, 'local, 'd> FnOnce(&mut App<'app, 'owner, 'local, 'd, I, Report>) -> R,
    {
        let mut place = domain::Place::default();
        let (result, cleanup) = self
            .storage
            .run(self.base, &mut place, report, op)
            .map_err(|error| Error::Create(format!("{:?}", error.kind())))?;
        match result {
            Ok(output) => Ok((output, cleanup)),
            Err(error) => Err(Error::Domain(error.cause().map_storage(|cause| *cause), cleanup)),
        }
    }

    pub fn try_install(self) -> Result<Run<()>, Error> {
        self.try_app(|_| (), &mut Shutdown)
    }

    #[track_caller]
    pub fn try_count<const SLOT: usize>(
        self,
        reason: &str,
        stmt: Statement<I, SLOT>,
    ) -> Result<i64, Error> {
        self.try_run(reason, move |driver, conn| {
            fibers::TEST.try_run(driver, stmt.run::<Value<i64>, _>(&conn, (), ()))
        })
    }

    fn prepare(
        db: database::Target<'sql>,
        limits: Limits,
        memory: Memory,
        base: settings::Config,
    ) -> Result<Self, Error> {
        let storage = db.plan::<I>(limits, memory).map_err(Error::Plan)?;
        Ok(Self { storage, base })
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
