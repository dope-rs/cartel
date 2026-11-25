use crate::api::{sql, task, tx};
use crate::port::Instance;
use crate::{api, port, protocol, schema};
use cartel_core::deadline;
use dope::core::driver::schedule::clock::timer;
use o3::buffer::{pool, write::{Sink as _, SpareExt as _}};
use port::requests;
use protocol::encode;
use std::borrow::Borrow;

#[derive(Clone, Copy)]
pub(super) struct Begin {
    isolation: tx::Isolation,
    access: tx::AccessMode,
    deferral: tx::Deferral,
}

impl Begin {
    pub(super) const fn new(
        level: tx::Isolation,
        access: tx::AccessMode,
        deferral: tx::Deferral,
    ) -> Self {
        Self {
            isolation: level,
            access,
            deferral,
        }
    }

    pub(super) fn encode<'d>(
        self,
        pool: &pool::Pool,
    ) -> Result<requests::Complete<'d>, crate::Error> {
        let mut span = requests::try_acquire(pool)?;
        let mut out = encode::Writer(span.spare());
        let result = self.write(&mut out);
        out.0.commit();
        result?;
        requests::Body::from(span).try_complete()
    }

    fn write(self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        let mut edit = out.unnamed()?;
        let (prefix, spare) = edit.parts();
        let mut sql = encode::Writer(spare);
        let result = (|| {
            sql.write_slice(b"BEGIN")?;
            match self.isolation {
                tx::Isolation::Default => {}
                tx::Isolation::ReadCommitted => {
                    sql.write_slice(b" ISOLATION LEVEL READ COMMITTED")?;
                }
                tx::Isolation::RepeatableRead => {
                    sql.write_slice(b" ISOLATION LEVEL REPEATABLE READ")?;
                }
                tx::Isolation::Serializable => {
                    sql.write_slice(b" ISOLATION LEVEL SERIALIZABLE")?;
                }
            }
            match self.access {
                tx::AccessMode::Default => {}
                tx::AccessMode::ReadWrite => sql.write_slice(b" READ WRITE")?,
                tx::AccessMode::ReadOnly => sql.write_slice(b" READ ONLY")?,
            }
            match self.deferral {
                tx::Deferral::Default => {}
                tx::Deferral::Deferred => sql.write_slice(b" DEFERRABLE")?,
            }
            Ok(())
        })();
        sql.parsed(prefix, result)?;
        edit.commit();
        encode::bind::unnamed(out)?;
        out.sync()
    }
}

#[derive(Clone, Copy)]
pub(super) enum Quoted {
    Savepoint,
    ReleaseSavepoint,
    RollbackToSavepoint,
    Listen,
    Unlisten,
}

impl Quoted {
    pub(super) fn request(self, name: &crate::Identifier) -> Request<'_> {
        Request {
            sql: Sql::Quoted(self, name),
            extra: Extra::Plain,
        }
    }
}

#[derive(Clone, Copy)]
enum Sql<'a> {
    Raw(&'a str),
    StatementTimeout(sql::Timeout),
    Quoted(Quoted, &'a str),
}

impl Sql<'_> {
    fn write(self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        match self {
            Self::Raw(sql) => {
                if let Some(position) = sql.bytes().position(|byte| byte == 0) {
                    return Err(encode::Error::StatementSqlNul { position });
                }
                out.write_slice(sql.as_bytes())?;
            }
            Self::StatementTimeout(timeout) => {
                out.write_slice(b"SET LOCAL statement_timeout TO ")?;
                out.write_u32(timeout.milliseconds())?;
            }
            Self::Quoted(cmd, name) => {
                match cmd {
                    Quoted::Savepoint => out.write_slice(b"SAVEPOINT \"")?,
                    Quoted::ReleaseSavepoint => {
                        out.write_slice(b"RELEASE SAVEPOINT \"")?;
                    }
                    Quoted::RollbackToSavepoint => {
                        out.write_slice(b"ROLLBACK TO SAVEPOINT \"")?;
                    }
                    Quoted::Listen => out.write_slice(b"LISTEN \"")?,
                    Quoted::Unlisten => out.write_slice(b"UNLISTEN \"")?,
                }
                let mut parts = name.split('"');
                if let Some(first) = parts.next() {
                    out.write_slice(first.as_bytes())?;
                }
                for part in parts.by_ref() {
                    out.write_slice(b"\"\"")?;
                    out.write_slice(part.as_bytes())?;
                }
                out.write_byte(b'"')?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) struct Request<'a> {
    sql: Sql<'a>,
    extra: Extra<'a>,
}

impl<'a> Request<'a> {
    pub(super) fn raw(sql: &'a str) -> Self {
        Self::raw_extra(sql, Extra::Plain)
    }

    pub(super) fn raw_extra(sql: &'a str, extra: Extra<'a>) -> Self {
        Self {
            sql: Sql::Raw(sql),
            extra,
        }
    }

    pub(super) fn timeout(timeout: sql::Timeout) -> Self {
        Self {
            sql: Sql::StatementTimeout(timeout),
            extra: Extra::Plain,
        }
    }

    pub(in crate::api) fn encode<'d, I: Instance, const ID: u8>(
        self,
        port: &port::Port<'d, I, ID>,
        frame: impl Frame,
    ) -> Result<requests::Complete<'d>, crate::Error> {
        let mut span = frame.try_acquire(&port.requests)?;
        let mut out = encode::Writer(span.spare());
        let result = self.write(&mut out);
        out.0.commit();
        result?;
        requests::Body::from(span).try_complete()
    }

    fn write(self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        let mut edit = out.unnamed()?;
        let (prefix, spare) = edit.parts();
        let mut sql = encode::Writer(spare);
        let result = self.sql.write(&mut sql);
        sql.parsed(prefix, result)?;
        edit.commit();
        encode::bind::unnamed(out)?;
        match self.extra {
            Extra::Plain => {}
            Extra::CopyIn { data } => {
                out.copy_data(data)?;
                out.copy_done()?;
            }
            Extra::CopyInOpen => return Ok(()),
        }
        out.sync()
    }
}

#[derive(Clone, Copy)]
pub(super) enum Extra<'a> {
    Plain,
    CopyIn { data: &'a [u8] },
    CopyInOpen,
}

pub(in crate::api) fn typed<'p, 'd, Q, I, const CLOSE: bool, const ID: u8>(
    port: &port::Port<'d, I, ID>,
    params: impl Borrow<Q::Params<'p>>,
    frame: impl Frame,
) -> Result<requests::Complete<'d>, crate::Error>
where
    Q: schema::TypedQuery,
    I: Instance,
{
    if !schema::contains::<I::Queries, Q>() {
        return Err(crate::Error::QueryMetadata);
    }
    let mut span = frame.try_acquire(&port.requests)?;
    let query = schema::QueryMeta::validate::<Q>()?;
    query.write::<CLOSE, 1, _>(&mut span, [params])?;
    requests::Body::from(span).try_complete()
}

pub(in crate::api) fn group<'port, 'd: 'port, Q, I, const ID: u8, const N: usize>(
    port: &'port port::Port<'d, I, ID>,
    params: [Q::Params<'_>; N],
    frame: impl Frame,
) -> Result<(
    requests::Complete<'d>,
    o3::depot::arena::pool::Unique<
        'port,
        o3::depot::arena::pool::shared::Resident<port::replies::groups::State<'d>>,
        (),
        o3::depot::arena::pool::shared::Initialized,
    >,
), crate::Error>
where
    Q: schema::TypedQuery,
    I: Instance,
{
    if !schema::contains::<I::Queries, Q>() {
        return Err(crate::Error::QueryMetadata);
    }
    let access = port.diagnostics.as_ref().ok_or(crate::Error::GroupDisabled)?;
    let collector = access.prepare()?;
    let mut span = frame.try_acquire(&port.requests)?;
    schema::QueryMeta::validate::<Q>()?.write::<true, N, _>(&mut span, params)?;
    let frame = requests::Body::from(span).try_complete()?;
    Ok((frame, collector))
}

pub struct Acquired<'d> {
    pub(in crate::api) frame: pool::Span,
    pub(in crate::api) alarm: timer::Alarm<'d, true>,
}

pub(super) trait Input<'d>: Sized {
    type Frame: Frame;
    type Clock: Into<task::Budget<'d>> + deadline::Start<'d>;

    fn into_parts(self, source: deadline::Source<'d>) -> (Self::Frame, Self::Clock);

    fn collect<'p, 'app, 'port: 'app, B: ?Sized, I, Q, D, const ID: u8>(
        self,
        client: api::Context<'app, 'port, 'd, B, I, ID>,
        target: D,
        params: Q::Params<'p>,
    ) -> impl dope_fiber::abi::Fiber<
        'd,
        Output = Result<
            api::results::Collection<
                cartel_core::reply::Batch<
                    'port, 'd, port::replies::Row<'d>,
                    port::replies::ReplyFailure<'d>, port::replies::Tag<'d>,
                >,
                Q::Row,
            >,
            crate::reply::Error<'d, ID>,
        >,
    >
    where
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        Q: schema::TypedQuery<Result = schema::result::Rows>,
        I::Queries: schema::HasGroup<Q::Group>,
        D: Copy + Into<Option<api::Target<'d, ID>>>;
}

impl<'d> Input<'d> for () {
    type Frame = ();
    type Clock = deadline::Source<'d>;

    fn into_parts(self, source: Self::Clock) -> ((), Self::Clock) {
        ((), source)
    }

    fn collect<'p, 'app, 'port: 'app, B: ?Sized, I, Q, D, const ID: u8>(
        self,
        client: api::Context<'app, 'port, 'd, B, I, ID>,
        target: D,
        params: Q::Params<'p>,
    ) -> impl dope_fiber::abi::Fiber<
        'd,
        Output = Result<
            api::results::Collection<
                cartel_core::reply::Batch<
                    'port, 'd, port::replies::Row<'d>,
                    port::replies::ReplyFailure<'d>, port::replies::Tag<'d>,
                >,
                Q::Row,
            >,
            crate::reply::Error<'d, ID>,
        >,
    >
    where
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        Q: schema::TypedQuery<Result = schema::result::Rows>,
        I::Queries: schema::HasGroup<Q::Group>,
        D: Copy + Into<Option<api::Target<'d, ID>>>,
    {
        task::raw::Collect::<B, I, Q, D, ID>::new(client, target, params)
    }
}

impl<'d> Input<'d> for Acquired<'d> {
    type Frame = pool::Span;
    type Clock = timer::Alarm<'d, true>;

    fn into_parts(self, _: deadline::Source<'d>) -> (Self::Frame, Self::Clock) {
        (self.frame, self.alarm)
    }

    fn collect<'p, 'app, 'port: 'app, B: ?Sized, I, Q, D, const ID: u8>(
        self,
        client: api::Context<'app, 'port, 'd, B, I, ID>,
        target: D,
        params: Q::Params<'p>,
    ) -> impl dope_fiber::abi::Fiber<
        'd,
        Output = Result<
            api::results::Collection<
                cartel_core::reply::Batch<
                    'port, 'd, port::replies::Row<'d>,
                    port::replies::ReplyFailure<'d>, port::replies::Tag<'d>,
                >,
                Q::Row,
            >,
            crate::reply::Error<'d, ID>,
        >,
    >
    where
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        Q: schema::TypedQuery<Result = schema::result::Rows>,
        I::Queries: schema::HasGroup<Q::Group>,
        D: Copy + Into<Option<api::Target<'d, ID>>>,
    {
        let next = typed::<Q, I, true, ID>(client.port, &params, self.frame);
        drop(params);
        task::raw::Eager::<B, I, D, api::ExtractAll<Q::Row, ID>, (), false, ID>::new(
            client, target, next, self.alarm,
        )
    }
}

pub(super) trait Frame {
    fn try_acquire(self, pool: &pool::Pool) -> Result<pool::Span, crate::Error>;
}

impl Frame for () {
    fn try_acquire(self, pool: &pool::Pool) -> Result<pool::Span, crate::Error> {
        requests::try_acquire(pool)
    }
}

impl Frame for pool::Span {
    fn try_acquire(self, _: &pool::Pool) -> Result<pool::Span, crate::Error> {
        Ok(self)
    }
}
