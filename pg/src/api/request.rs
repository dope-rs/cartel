use crate::api::{self, sql, tx};
use crate::port::replies::groups::Collector;
use crate::port::{self, Instance};
use crate::protocol::encode::{
    self,
    bind::{unnamed, write},
};
use crate::schema::{self, groups};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::base::cell::region;
use o3::buffer::{
    pool::{Pool, Span},
    write::{Commit, Sink as _, SpareExt as _},
};
use o3::depot::arena::pool::{self, shared};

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
    Begin {
        isolation: tx::Isolation,
        access: tx::AccessMode,
        deferral: tx::Deferral,
    },
    StatementTimeout(sql::Timeout),
    Quoted(Quoted, &'a str),
}

impl Sql<'_> {
    fn write(self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        match self {
            Self::Begin {
                isolation: level,
                access,
                deferral,
            } => {
                out.write_slice(b"BEGIN")?;
                match level {
                    tx::Isolation::Default => {}
                    tx::Isolation::ReadCommitted => {
                        out.write_slice(b" ISOLATION LEVEL READ COMMITTED")?;
                    }
                    tx::Isolation::RepeatableRead => {
                        out.write_slice(b" ISOLATION LEVEL REPEATABLE READ")?;
                    }
                    tx::Isolation::Serializable => {
                        out.write_slice(b" ISOLATION LEVEL SERIALIZABLE")?;
                    }
                }
                match access {
                    tx::AccessMode::Default => {}
                    tx::AccessMode::ReadWrite => out.write_slice(b" READ WRITE")?,
                    tx::AccessMode::ReadOnly => out.write_slice(b" READ ONLY")?,
                }
                match deferral {
                    tx::Deferral::Default => {}
                    tx::Deferral::Deferred => out.write_slice(b" DEFERRABLE")?,
                }
            }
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
    pub(super) fn begin(
        level: tx::Isolation,
        access: tx::AccessMode,
        deferral: tx::Deferral,
    ) -> Self {
        Self {
            sql: Sql::Begin {
                isolation: level,
                access,
                deferral,
            },
            extra: Extra::Plain,
        }
    }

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

    pub(in crate::api) fn encode(
        self,
        pool: &Pool,
        frame: impl api::Frame,
    ) -> Result<NonEmpty<Span>, crate::Error> {
        let mut span = frame.try_acquire(pool)?;
        let mut out = encode::Writer(span.spare());
        let result = self.write(&mut out);
        Commit::commit(out.0);
        result?;
        NonEmpty::try_new(span).map_err(|rejected| crate::Error::RequestLoad(rejected.discard()))
    }

    fn write(self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        let mut edit = out.unnamed()?;
        let (prefix, spare) = edit.parts();
        let mut sql = encode::Writer(spare);
        let result = self.sql.write(&mut sql);
        sql.parsed(prefix, result)?;
        edit.commit();
        unnamed(out)?;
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

pub(in crate::api) fn group<
    'port,
    'd: 'port,
    Q,
    I,
    GroupPath,
    ItemPath,
    const ID: u8,
    const N: usize,
>(
    port: &'port port::Port<'d, I, ID>,
    params: [Q::Params<'_>; N],
    frame: impl api::Frame,
) -> Result<
    (
        NonEmpty<Span>,
        pool::raw::Unique<
            'port,
            shared::Resident<region::Value<region::Identity<'d, 1>, Collector>>,
            (),
            shared::Initialized,
        >,
    ),
    crate::Error,
>
where
    Q: schema::TypedQuery,
    I: Instance,
    <I::Queries as schema::QuerySet>::Groups: groups::List<(Q, GroupPath, ItemPath)>,
{
    let collect = port
        .diagnostics
        .as_ref()
        .ok_or(crate::Error::GroupDisabled)?
        .prepare()?;
    let mut span = frame.try_acquire(&port.requests.frames)?;
    write::<Q, _, true, N>(&mut span, params)?;
    let frame = NonEmpty::try_new(span)
        .map_err(|rejected| crate::Error::RequestLoad(rejected.discard()))?;
    Ok((frame, collect))
}
