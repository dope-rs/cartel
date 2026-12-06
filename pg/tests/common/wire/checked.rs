use crate::common::port::{Queries, Reply};
use crate::common::postgres::{self, Error, Frame, group, startup, startup::Stream as _};
use crate::common::topology;
use cartel_pg::{
    api::results::Row,
    port,
    schema::{QuerySet, groups},
};
use cartel_pg::{
    port::config,
    protocol::value::encode::{Arguments, Parameters},
    schema,
    schema::result,
};
use dope::{
    core::{client::provider, executor::drive},
    manifold::timing::Throughput,
};
use dope_test::alloc::Tracker;
use dope_test::harness::{GUARD, peer};
use o3::buffer::pool;
use std::{
    cell::Cell,
    io::{self, Write as _},
    iter,
};

pub struct Database;

impl schema::QuerySet for Database {
    type Groups = (TextQuery, (MixedRow, (Empty, (ArrayQuery, ()))));
    const PREPARE: schema::Prepare<'_, Self> = schema::Prepare::fixed::<
        { schema::Prepare::<Self>::size() },
        { schema::Prepare::<Self>::QUERIES },
    >();
}

pub struct TextQuery;
pub struct ArrayQuery<const SCALAR: bool = false>;
pub struct Empty;

cartel_pg::pg_database! {
    pub struct TextRow {
        pub lease: i64,
        pub name: String,
    }

    pub struct MixedRow {
        pub low: i64,
        pub middle: i32,
        pub active: bool,
        pub tags: cartel_pg::Jsonb,
        pub high: i64,
    }


    impl MixedRow {
        #[query(all)]
        pub fn all_rows() -> Vec<MixedRow> {
            (
                r#"SELECT "low","middle","active","tags","high" FROM "mixed" AS q0_0"#,
                (),
            )
        }
    }


}

impl schema::TypedQuery for TextQuery {
    type Wire<'d> = &'d [u8];
    type Params<'p> = ();
    type Row = TextRow;
    type Result = result::Rows;
    const STATEMENT_NAME: &str = "text";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const BIND: schema::Bind<'static, Self> =
        schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 2;
}

impl<const SCALAR: bool> schema::TypedQuery for ArrayQuery<SCALAR> {
    type Wire<'d> = &'d [u8];
    type Params<'p> = ();
    type Row = Vec<String>;
    type Result = result::Rows<SCALAR>;
    const STATEMENT_NAME: &str = if SCALAR { "scalararray" } else { "namearray" };
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const BIND: schema::Bind<'static, Self> = if SCALAR {
        schema::Bind::fixed::<{ schema::Bind::<ArrayQuery<true>>::size() }>()
    } else {
        schema::Bind::fixed::<{ schema::Bind::<ArrayQuery<false>>::size() }>()
    };
    const N_RESULT_COLS: u16 = 1;
}

impl schema::QueryGroup for TextQuery {
    type Items = (TextQuery, ());
}

impl schema::QueryGroup for Empty {
    type Items = ();
}

impl schema::QueryGroup for ArrayQuery {
    type Items = (ArrayQuery, (ArrayQuery<true>, ()));
}

impl ArrayQuery {
    pub const NULL: &[u8] = b"\0\x01\xff\xff\xff\xff";

    pub fn wire(values: &[&[u8]], trailing: &[u8]) -> Vec<u8> {
        let length =
            20 + values.iter().map(|value| 4 + value.len()).sum::<usize>() + trailing.len();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&1u16.to_be_bytes());
        bytes.extend_from_slice(&(length as i32).to_be_bytes());
        bytes.extend_from_slice(&1i32.to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        bytes.extend_from_slice(&25u32.to_be_bytes());
        bytes.extend_from_slice(&(values.len() as i32).to_be_bytes());
        bytes.extend_from_slice(&1i32.to_be_bytes());
        for value in values {
            bytes.extend_from_slice(&(value.len() as i32).to_be_bytes());
            bytes.extend_from_slice(value);
        }
        bytes.extend_from_slice(trailing);
        bytes
    }
}

impl Database {
    pub fn begin(socket: &peer::Stream<'_>) -> Result<(), Error> {
        Self::start(socket)?;
        postgres::read_empty(socket, b'S')
    }

    pub fn complete(socket: &peer::Stream<'_>, id: i64, name: &[u8]) -> Result<(), peer::Error> {
        socket.write_all(&Frame::new(b'2', &[]).encode())?;
        socket.write_all(&Frame::new(b'D', &Self::text(id, name)).encode())?;
        socket.write_all(&Frame::new(b'C', b"SELECT 1\0").encode())
    }

    pub fn text(lease: i64, name: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&2i16.to_be_bytes());
        bytes.extend_from_slice(&8i32.to_be_bytes());
        bytes.extend_from_slice(&lease.to_be_bytes());
        bytes.extend_from_slice(&(name.len() as i32).to_be_bytes());
        bytes.extend_from_slice(name);
        bytes
    }

    pub fn mixed(low: i64, middle: i32, active: u8, tags: &[u8], high: i64) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&5i16.to_be_bytes());
        for value in [
            low.to_be_bytes().as_slice(),
            middle.to_be_bytes().as_slice(),
            &[active],
            tags,
            high.to_be_bytes().as_slice(),
        ] {
            bytes.extend_from_slice(&(value.len() as i32).to_be_bytes());
            bytes.extend_from_slice(value);
        }
        bytes
    }

    pub fn description(oids: &[u32]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(oids.len() as u16).to_be_bytes());
        for oid in oids {
            bytes.push(0);
            bytes.extend_from_slice(&0u32.to_be_bytes());
            bytes.extend_from_slice(&0u16.to_be_bytes());
            bytes.extend_from_slice(&oid.to_be_bytes());
            bytes.extend_from_slice(&(-1i16).to_be_bytes());
            bytes.extend_from_slice(&(-1i32).to_be_bytes());
            bytes.extend_from_slice(&0u16.to_be_bytes());
        }
        bytes
    }
    pub fn serve_timers(socket: &peer::Stream<'_>, row: &[u8]) -> Result<(), Error> {
        Self::serve(socket, [1, 9, 9].map(|count| iter::repeat_n(row, count)))?;
        Self::accept(socket)?;
        socket.write_all(&Frame::new(b'A', b"\0\0\0\x01next\0ready\0").encode())?;
        Self::rows(socket, [row])?;
        socket.write_all(startup::IDLE)?;
        postgres::read_empty(socket, b'S')?;
        socket.write_all(&Frame::new(b'2', &[]).encode())?;
        for _ in 0..9 {
            socket.write_all(&Frame::new(b'D', row).encode())?;
        }
        socket.write_all(&Frame::new(b'C', b"SELECT 9\0").encode())?;
        socket.write_all(&Frame::new(b'E', group::COMMAND_ERROR).encode())?;
        socket.write_all(startup::IDLE)?;
        Ok(())
    }

    pub(crate) fn start(socket: &peer::Stream<'_>) -> Result<(), Error> {
        startup::read(socket)?;
        socket.write_all(&Frame::new(b'R', &0u32.to_be_bytes()).encode())?;
        socket.write_all(startup::IDLE)?;
        loop {
            let (tag, body) = socket.frame()?;
            match tag {
                b'P' => socket.write_all(&Frame::new(b'1', &[]).encode())?,
                b'D' => {
                    if body.get(1..) == Some(b"bind\0") {
                        socket.write_all(
                            &Frame::new(b't', b"\0\x03\0\0\0\x17\0\0\0\x19\0\0\x03\xf1").encode(),
                        )?;
                        socket.write_all(&Frame::new(b'n', &[]).encode())?;
                        continue;
                    }
                    let oids: &[u32] = if body.get(1..) == Some(b"text\0") {
                        &[20, 25]
                    } else if body.get(1..) == Some(b"namearray\0")
                        || body.get(1..) == Some(b"scalararray\0")
                    {
                        &[1009]
                    } else {
                        &[20, 23, 16, 3802, 20]
                    };
                    socket.write_all(&Frame::new(b't', &0u16.to_be_bytes()).encode())?;
                    socket.write_all(&Frame::new(b'T', &Self::description(oids)).encode())?;
                }
                b'S' => break,
                _ => return Err(Error::UnexpectedRequest),
            }
        }
        socket.write_all(startup::IDLE)?;
        Ok(())
    }

    pub fn serve<'a, R: IntoIterator<Item = &'a [u8]>>(
        socket: &peer::Stream<'_>,
        queries: impl IntoIterator<Item = R>,
    ) -> Result<(), Error> {
        Self::start(socket)?;
        for rows in queries {
            Self::accept(socket)?;
            Self::rows(socket, rows)?;
            socket.write_all(startup::IDLE)?;
        }
        Ok(())
    }

    fn accept(socket: &peer::Stream<'_>) -> Result<(), Error> {
        loop {
            let (tag, _) = socket.frame()?;
            match tag {
                b'B' | b'E' => {}
                b'S' => break,
                _ => return Err(Error::UnexpectedRequest),
            }
        }
        socket.write_all(&Frame::new(b'2', &[]).encode())?;
        Ok(())
    }

    fn rows<'a>(
        socket: &peer::Stream<'_>,
        rows: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<(), Error> {
        let mut count = 0;
        for bytes in rows {
            socket.write_all(&Frame::new(b'D', bytes).encode())?;
            count += 1;
        }
        socket.write_all(&Frame::new(b'C', format!("SELECT {count}\0").as_bytes()).encode())?;
        Ok(())
    }

    pub fn config() -> Result<config::Config, config::Error> {
        config::Config::new(config::Capacities {
            connections: 1,
            inflight: 1,
            admission_waiters: 1,
            requests: config::Request {
                frames: 1,
                frame_bytes: 512,
            },
            responses: config::Response {
                items: 8,
                bytes: 4096,
                frame_bytes: 4096,
            },
            notifications: config::Notification {
                items: 1,
                bytes: 64,
            },
        })
    }
}

pub const OVERSIZED: &str = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

pub struct Bind;

impl schema::QuerySet for Bind {
    type Groups = (Bind, ());
    const PREPARE: schema::Prepare<'_, Self> = schema::Prepare::fixed::<
        { schema::Prepare::<Self>::size() },
        { schema::Prepare::<Self>::QUERIES },
    >();
}

pub struct CountedBind;

impl schema::TypedQuery for CountedBind {
    type Wire<'d> = &'d [u8];
    type Params<'p> = (&'p Cell<usize>, &'p Cell<usize>);
    type Row = MixedRow;
    type Result = result::Rows;
    const STATEMENT_NAME: &str = "count_projection";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const BIND: schema::Bind<'static, Self> =
        schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 5;
}

impl<'p> Parameters<CountedBind> for (&'p Cell<usize>, &'p Cell<usize>) {
    fn bind((calls, ordinal): &Self) -> impl Arguments {
        calls.set(calls.get() + 1);
        ordinal.set(calls.get());
    }
}

impl schema::TypedQuery for Bind {
    type Wire<'d> = pool::Span;
    type Params<'p> = (i32, &'p str, &'p [&'p str]);
    type Row = ();
    type Result = result::Command;
    const STATEMENT_NAME: &str = "bind";
    const SQL: &str = "INSERT INTO bindings VALUES ($1, $2, $3)";
    const PARAM_OIDS: &[u32] = &[23, 25, 1009];
    const BIND: schema::Bind<'static, Self> =
        schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 0;
}

impl<'p> Parameters<Bind> for (i32, &'p str, &'p [&'p str]) {
    fn bind(params: &Self) -> impl Arguments {
        (&params.0, (params.1, (params.2, ())))
    }
}

impl schema::QueryGroup for Bind {
    type Items = (Self, (CountedBind, ()));
}

impl Bind {
    pub const BODY: &[u8] = b"\0bind\0\0\x01\0\x01\0\x03\
        \0\0\0\x04\0\0\0\x07\0\0\0\x02ok\
        \0\0\0\x19\0\0\0\x01\0\0\0\0\0\0\0\x19\
        \0\0\0\x01\0\0\0\x01\0\0\0\x01x\0\x01\0\x01";

    pub fn serve(socket: &mut &peer::Stream<'_>) -> Result<Vec<Vec<u8>>, Error> {
        Database::start(socket)?;
        let mut received = Vec::new();
        loop {
            let mut tag = [0];
            if socket.read(&mut tag)? == 0 {
                return Ok(received);
            }
            let body = startup::read(socket)?;
            let tag = tag[0];
            if tag != b'B' {
                return Err(Error::UnexpectedRequest);
            }
            let command = if body.as_slice() == Self::BODY {
                &b"INSERT 0 1\0"[..]
            } else {
                b"SELECT 0\0"
            };
            received.push(body);
            for (expected, bytes) in [(b'E', &b"\0\0\0\0\0"[..]), (b'S', &b""[..])] {
                let (tag, body) = socket.frame()?;
                if tag != expected || body != bytes {
                    return Err(Error::UnexpectedRequest);
                }
            }
            socket.write_all(
                &[
                    Frame::new(b'2', &[]).encode(),
                    Frame::new(b'C', command).encode(),
                    Frame::new(b'Z', b"I").encode(),
                ]
                .concat(),
            )?;
        }
    }
}

impl Database {
    pub fn row<Q, GroupPath, ItemPath>(
        bytes: &[u8],
        check: impl for<'port, 'd> FnOnce(Row<'port, 'd, Q::Row>),
    ) -> [usize; 4]
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        <<Database as port::Instance>::Queries as QuerySet>::Groups:
            groups::List<(Q, GroupPath, ItemPath)>,
        for<'p> Q::Params<'p>: Default,
    {
        let received =
            |outcome: provider::Finished<'_, topology::Error<'_>, Result<[usize; 4], String>>| {
                match outcome {
                    Ok(row) => Some(row),
                    Err(error) => {
                        let _ = writeln!(
                            io::stderr(),
                            "row session {:?}, output {:?}",
                            error.cause,
                            error.output
                        );
                        None
                    }
                }
            };
        let row = peer::TcpScript::with(
            |socket| Database::serve(socket, [[bytes]]),
            |server| {
                let plan = Queries::try_config()
                    .map_err(topology::Error::Credentials)
                    .and_then(|login| {
                        Database::config()
                            .map(|config| port::Port::<Database>::plan(login, config))
                            .map_err(topology::Error::Config)
                    });
                let plan = match plan {
                    Ok(plan) => plan,
                    Err(error) => return received(Err(provider::Diagnostic::build(&error))),
                };
                let row = topology::session::<true, _, _, _, _, _>(
                    plan,
                    server.addr(),
                    (1, 1_000),
                    Throughput,
                    |app| {
                        let client = app.root_client();
                        let ready = app.drive(client.wait_ready())?;
                        let (result, counts) = Tracker::measure(|| {
                            let row = match ready {
                                Ok(()) => app.drive(
                                    client.run_first::<Q, GroupPath, ItemPath, Row<'_, '_, _>>(
                                        Default::default(),
                                    ),
                                )?,
                                Err(error) => Err(error),
                            };
                            Ok::<_, drive::Error>(
                                row.map(check)
                                    .map_err(|error| format!("{:?}", Reply::from(&error))),
                            )
                        });
                        Ok::<_, drive::Error>(result?.map(|()| counts))
                    },
                    received,
                );
                if matches!(&row, Some(Ok(_))) {
                    server.finish().expect("row peer").expect("row script");
                }
                row
            },
        )
        .expect("row listener");
        row.expect("row session").expect("PostgreSQL row")
    }
}

impl Database {
    pub const DETACHED_RESPONSES: [&[u8]; 2] = [
    &postgres::SELECT_ONE_IDLE,
    b"D\0\0\0\x0b\0\x01\0\0\0\x011E\0\0\0\x25SERROR\0VERROR\0C23505\0Mduplicate\0\0Z\0\0\0\x05I",
];

    /// BEGIN must follow the stream's Sync without waiting for its response.
    pub fn streamed(listener: &mut peer::TcpAcceptor<'_>) -> Result<(), Error> {
        let socket = listener.accept()?;
        socket.prepare()?;
        Database::start(&socket)?;
        socket.read_wait(Some(GUARD))?;
        for expected in *b"BESPBES" {
            let (tag, body) = socket.frame()?;
            if tag != expected {
                return Err(Error::UnexpectedRequest);
            }
            if expected == b'S' && !body.is_empty() {
                return Err(Error::NonemptyFrame);
            }
        }
        socket.write_all(
            &[
                Frame::new(b'E', group::COMMAND_ERROR).encode(),
                Frame::new(b'Z', b"I").encode(),
                Frame::new(b'C', b"BEGIN\0").encode(),
                Frame::new(b'Z', b"T").encode(),
            ]
            .concat(),
        )?;
        postgres::read_empty(&socket, b'S')?;
        socket.write_all(
            &[
                Frame::new(b'C', b"ROLLBACK\0").encode(),
                Frame::new(b'Z', b"I").encode(),
            ]
            .concat(),
        )?;
        socket.read_closed()
    }

    pub fn throttled(listener: &mut peer::TcpAcceptor<'_>) -> Result<(), Error> {
        let mut socket = listener.accept()?;
        socket.try_start(None)?;
        socket.read_wait(Some(GUARD))?;
        for (command, status) in [
            (b"SELECT 1\0".as_slice(), b"I"),
            (b"BEGIN\0".as_slice(), b"T"),
            (b"COMMIT\0".as_slice(), b"I"),
            (b"SELECT 1\0".as_slice(), b"I"),
        ] {
            postgres::read_empty(&socket, b'S')?;
            socket.write_all(
                &[
                    Frame::new(b'C', command).encode(),
                    Frame::new(b'Z', status).encode(),
                ]
                .concat(),
            )?;
        }
        socket.read_closed()
    }

    pub fn unfinished(listener: &mut peer::TcpAcceptor<'_>, rejected: bool) -> Result<(), Error> {
        let mut socket = listener.accept()?;
        socket.try_start(None)?;
        socket.read_wait(Some(GUARD))?;
        postgres::read_empty(&socket, b'S')?;
        socket.write_all(
            &[
                Frame::new(b'C', b"BEGIN\0").encode(),
                Frame::new(b'Z', b"T").encode(),
            ]
            .concat(),
        )?;
        postgres::read_empty(&socket, b'S')?;
        let response = if rejected {
            Frame::new(b'E', group::COMMAND_ERROR)
        } else {
            Frame::new(b'C', b"COMMIT\0")
        };
        socket.write_all(
            &[
                response.encode(),
                Frame::new(b'Z', if rejected { b"E" } else { b"T" }).encode(),
            ]
            .concat(),
        )?;
        socket.read_closed()?;
        let mut socket = listener.accept()?;
        socket.try_start(None)?;
        socket.read_wait(Some(GUARD))?;
        postgres::read_empty(&socket, b'S')?;
        socket.write_all(&postgres::SELECT_ONE_IDLE)?;
        socket.read_closed()
    }

    pub fn ended(
        listener: &mut peer::TcpAcceptor<'_>,
        invalid: bool,
        external: bool,
    ) -> Result<(), Error> {
        let mut socket = listener.accept()?;
        socket.try_start(None)?;
        socket.read_wait(Some(GUARD))?;
        postgres::read_empty(&socket, b'S')?;
        postgres::read_empty(&socket, b'S')?;
        socket.write_all(
            &[
                Frame::new(b'C', if external { b"BEGIN\0" } else { b"SELECT 1\0" }).encode(),
                Frame::new(b'Z', if external { b"T" } else { b"I" }).encode(),
                Frame::new(b'C', b"BEGIN\0").encode(),
                Frame::new(b'Z', if invalid { b"I" } else { b"T" }).encode(),
            ]
            .concat(),
        )?;
        if !invalid && !external {
            postgres::read_empty(&socket, b'S')?;
            socket.write_all(
                &[
                    Frame::new(b'C', b"ROLLBACK\0").encode(),
                    Frame::new(b'Z', b"I").encode(),
                ]
                .concat(),
            )?;
        }
        socket.read_closed()?;
        let mut socket = listener.accept()?;
        socket.try_start(None)?;
        socket.read_wait(Some(GUARD))?;
        for _ in 0..2 {
            postgres::read_empty(&socket, b'S')?;
            socket.write_all(&postgres::SELECT_ONE_IDLE)?;
        }
        socket.read_closed()
    }
}
