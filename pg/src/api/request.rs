use crate::api::{self, sql, tx};
use crate::port::replies::groups;
use crate::port::{self, Instance};
use crate::protocol::encode::{
    self,
    bind::{BEGIN, UNNAMED_EXECUTE, owned},
};
use crate::schema::TypedQuery;
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::{
    pool::{Pool, Span},
    write::{Commit, Sink as _, SpareExt as _},
};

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
        deferrable: bool,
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
                deferrable: deferred,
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
                if deferred {
                    out.write_slice(b" DEFERRABLE")?;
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
                let prefix: &[u8] = match cmd {
                    Quoted::Savepoint => b"SAVEPOINT \"",
                    Quoted::ReleaseSavepoint => b"RELEASE SAVEPOINT \"",
                    Quoted::RollbackToSavepoint => b"ROLLBACK TO SAVEPOINT \"",
                    Quoted::Listen => b"LISTEN \"",
                    Quoted::Unlisten => b"UNLISTEN \"",
                };
                out.quoted(prefix, name, b"\"")?;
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
    pub(super) fn begin<const DEFAULT: bool>(
        pool: &Pool,
        options: tx::Options,
    ) -> Result<NonEmpty<Span>, crate::Error> {
        let mut span = pool.acquire().ok_or(crate::Error::RequestCapacity)?;
        if DEFAULT && let Ok(append) = span.try_append(BEGIN) {
            append.commit();
            return NonEmpty::try_new(span).map_err(Into::into);
        }
        let options = if DEFAULT {
            tx::Options::DEFAULT
        } else {
            options
        };
        Self {
            sql: Sql::Begin {
                isolation: options.isolation,
                access: options.access_mode,
                deferrable: options.deferrable,
            },
            extra: Extra::Plain,
        }
        .encode_in(span)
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
        self.encode_in(frame.try_acquire(pool)?)
    }

    fn encode_in(self, mut span: Span) -> Result<NonEmpty<Span>, crate::Error> {
        let mut out = encode::Writer(span.spare());
        let result = self.write(&mut out);
        Commit::commit(out.0);
        result?;
        NonEmpty::try_new(span).map_err(Into::into)
    }

    fn write(self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        let mut edit = out.unnamed()?;
        let (prefix, spare) = edit.parts();
        let mut sql = encode::Writer(spare);
        let result = self.sql.write(&mut sql);
        sql.parsed(prefix, result)?;
        edit.commit();
        out.write_slice(UNNAMED_EXECUTE)?;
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

pub(super) fn group<'port, 'd, Q: TypedQuery, I: Instance, const ID: u8, const N: usize>(
    port: &'port port::Port<'d, I, ID>,
    params: [Q::Params<'_>; N],
    frame: impl api::Frame,
) -> Result<(NonEmpty<Span>, groups::raw::Writer<'port, 'd>), crate::Error> {
    let collect = port
        .diagnostics
        .as_ref()
        .ok_or(crate::Error::GroupDisabled)?
        .prepare()?;
    let span = frame.try_acquire(&port.requests.frames)?;
    Ok((owned::<Q, true, N>(span, params)?, collect))
}
