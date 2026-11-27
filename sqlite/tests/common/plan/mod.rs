use crate::common::AssertReclaimed;
use cartel_sqlite::{
    Catalog, Connection, HasQuery, Installed, Limits, Memory, Statement, TypedQuery,
};
use cartel_sqlite::{database, open, runtime};
use dope_core::driver::{
    life::domain,
    result,
    settings::{self, claim, demands::slots, errors},
};
use dope_core::executor::{boot, drive, session};
use dope_manifold::timing::Throughput;
use dope_test::{fibers, scope};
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
    Install(Failure),
}

#[derive(Debug)]
pub enum Failure {
    Enter(runtime::Error),
    Boot(drive::Error),
    Install(open::Error),
}

#[derive(Debug)]
pub enum SchemaError {
    Open(open::Error),
    Rejected(i64),
}

impl From<open::Error> for SchemaError {
    fn from(error: open::Error) -> Self {
        Self::Open(error)
    }
}

impl From<cartel_sqlite::Error> for SchemaError {
    fn from(error: cartel_sqlite::Error) -> Self {
        Self::Open(open::Error::Step(error))
    }
}

#[derive(Clone, Copy)]
pub enum SchemaAttempt {
    MissingTable,
    Refusal,
    EarlyCommit,
    CommitFailure,
    Success,
}

impl SchemaAttempt {
    pub fn initialize(self, schema: open::Schema<'_>) -> Result<open::Schema<'_>, SchemaError> {
        let (schema, version) = schema.integer("PRAGMA user_version")?;
        assert_eq!(version, 0);
        let schema = schema
            .execute("CREATE TABLE draft(value BLOB)", ())?
            .execute("PRAGMA user_version=3", ())?;
        match self {
            Self::Refusal => Err(SchemaError::Rejected(3)),
            Self::MissingTable => Ok(schema),
            Self::EarlyCommit => Ok(schema.execute("COMMIT", ())?),
            Self::CommitFailure => Ok(schema
                .execute("CREATE TABLE items(id INTEGER PRIMARY KEY)", ())?
                .execute(
                    "CREATE TABLE child(id REFERENCES items DEFERRABLE INITIALLY DEFERRED)",
                    (),
                )?
                .execute("INSERT INTO child VALUES(1)", ())?),
            Self::Success => {
                let (schema, empty) = schema.first_blob("SELECT value FROM draft")?;
                assert_eq!(empty, None);
                let bytes = [3, 0, 7];
                let schema = schema.execute("INSERT INTO draft VALUES(?1)", (&bytes[..], ()))?;
                let (schema, stored) = schema.first_blob("SELECT value FROM draft")?;
                assert_eq!(stored.as_deref(), Some(bytes.as_slice()));
                let (schema, found) = schema.integer(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('draft') WHERE name='value')",
                )?;
                assert_eq!(found, 1);
                Ok(schema
                    .execute("CREATE TABLE items(id INTEGER PRIMARY KEY)", ())?
                    .execute("INSERT INTO items VALUES(11)", ())?)
            }
        }
    }
}

#[derive(Debug)]
pub enum Cause<'a, R> {
    Create(result::CreateKind<'a>),
    Close(domain::Cause<&'a runtime::Error>),
    Session(session::Error<'a, R>),
    Cleanup {
        output: Result<Result<R, session::Error<'a, R>>, Failure>,
        first: cartel_sqlite::Error,
        second: Option<cartel_sqlite::Error>,
    },
}

type Output<'a, R> = Result<Result<R, Failure>, Cause<'a, R>>;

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
        ) -> Result<R, Error>,
    {
        self.try_app(
            move |app| {
                let conn = app.root_client().map_err(Error::Client)?;
                op(app, conn)
            },
            &mut AssertReclaimed,
            |result| result.expect("SQLite scope"),
        )
    }

    pub fn try_app<F, R, Done, Report: dope_core::io::Report>(
        self,
        op: F,
        report: &mut Report,
        finish: impl for<'a> FnOnce(Output<'a, R>) -> Done,
    ) -> Done
    where
        F: for<'app, 'owner, 'local, 'd> FnOnce(
            &mut session::App<'app, 'owner, 'd, Installed<'local, 'd, I>, Report>,
        ) -> R,
    {
        let mut complete = session::Completion::new();
        let complete = &mut complete;
        scope::Driver::new(self.layout).try_run(
            self.storage,
            scope::Run::new::<runtime::Layout<'sql, I>, (), _, _>(move |storage, mut session| {
                let mut cleanup = open::Completion::new();
                let output = match session.drive(storage.pinned().install(&mut cleanup)) {
                    Ok(Ok(live)) => Ok(session.with_app(complete, live, |mut app| op(&mut app))),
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
            }),
            report,
            |outcome| match outcome {
                Ok(output) => finish(output),
                Err(scope::Error::Close(domain::Error::Storage(error))) => {
                    finish(Ok(Err(Failure::Enter(error.cause))))
                }
                Err(scope::Error::Create(error)) => finish(Err(Cause::Create(error.kind()))),
                Err(scope::Error::Close(error)) => finish(Err(Cause::Close(
                    error.cause().map_storage(|error| &error.cause),
                ))),
            },
        )
    }

    pub fn try_install(self) -> Result<(), Failure> {
        self.try_app(
            |_| (),
            &mut AssertReclaimed,
            |result| result.expect("SQLite scope"),
        )
    }

    pub fn try_count<Q: TypedQuery>(
        self,
        stmt: Statement<I, Q>,
    ) -> Result<Result<i64, Error>, Failure>
    where
        I: HasQuery<Q>,
    {
        self.try_run(move |driver, mut conn| {
            fibers::TEST
                .try_run(driver, stmt.fetch_one::<i64, _>(&mut conn, ()))
                .map_err(Error::Run)?
                .map_err(Error::Call)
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
