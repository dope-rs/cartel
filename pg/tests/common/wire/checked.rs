use crate::common::port::{Reply, try_plan};
use crate::common::postgres::{
    self, Error, Frame, accept::Listener as _, group, retire, startup, startup::Stream as _,
};
use crate::common::topology;
use cartel_pg::protocol::value::decode::RowReader;
use cartel_pg::{
    api::{results::Row, traits::Stream as _},
    port::{Instance, config, ready::RoundRobin},
    protocol::{Reason, value::encode::Parameters},
    reply,
    schema::{self, QuerySet, result},
};
use dope::{
    core::{BranchError, executor::drive},
    manifold::{network::client::topology::plan::Side, timing::Throughput},
};
use dope_test::alloc::Tracker;
use dope_test::harness::{GUARD, peer};
use o3::depot::array::init::Guard;
use std::{cell::Cell, fmt::Debug, mem::MaybeUninit, ops::ControlFlow};

pub struct Database;

impl QuerySet for Database {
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
        #[query(rows)]
        pub fn all_rows() -> cartel_pg::Rows<MixedRow> {
            (
                r#"SELECT "low","middle","active","tags","high" FROM "mixed" AS q0_0"#,
                (),
            )
        }
    }

    #[catalog(RangeQuery,)]
    pub struct RangeQuery;

    impl RangeQuery {
        #[query(rows)]
        pub fn bounds(label: &str, value: cartel_pg::Range<i64>) -> cartel_pg::Rows<cartel_pg::Range<i64>> {
            ("SELECT wide FROM cartel_pg_types WHERE v_string = $1 AND wide = $2", (label, value))
        }
    }
}

impl schema::QueryGroup for TextQuery {
    type Items = (TextQuery, (RecoverQuery, ()));
}

impl schema::QueryGroup for Empty {
    type Items = ();
}

impl schema::QueryGroup for ArrayQuery {
    type Items = (ArrayQuery, (ArrayQuery<true>, ()));
}

impl schema::TypedQuery for TextQuery {
    type Params<'p> = ();
    type Row = TextRow;
    type Result = result::Rows;
    const STATEMENT_NAME: &str = "text";
    const SQL: &str = "SELECT 1";
    const BIND: schema::Bind<'static, Self> =
        schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
}

pub struct RecoverQuery;
pub struct Recover;

impl schema::TypedQuery for RecoverQuery {
    type Params<'p> = ();
    type Row = (Recover, String);
    type Result = result::Rows;
    const STATEMENT_NAME: &str = "recover";
    const SQL: &str = "SELECT 1";
    const BIND: schema::Bind<'static, Self> =
        schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
}

impl schema::Row for Recover {
    type Description = i64;
    type Decoder = ();
    type View<'row> = bool;

    fn decode<'row>(reader: &mut RowReader<'row>) -> Result<bool, cartel_pg::Error> {
        match <i64 as schema::Row>::decode(reader) {
            Err(cartel_pg::Error::Protocol(Reason::ColumnWidth { column: 0, .. })) => Ok(true),
            result => result.map(|_| false),
        }
    }

    fn decode_owned(reader: &mut RowReader<'_>) -> Result<Self, cartel_pg::Error> {
        Self::decode(reader)?;
        Ok(Self)
    }
}

impl<const SCALAR: bool> schema::TypedQuery for ArrayQuery<SCALAR> {
    type Params<'p> = ();
    type Row = Vec<String>;
    type Result = result::Rows<SCALAR>;
    const STATEMENT_NAME: &str = if SCALAR { "scalararray" } else { "namearray" };
    const SQL: &str = "SELECT 1";
    const BIND: schema::Bind<'static, Self> = if SCALAR {
        schema::Bind::fixed::<{ schema::Bind::<ArrayQuery<true>>::size() }>()
    } else {
        schema::Bind::fixed::<{ schema::Bind::<ArrayQuery<false>>::size() }>()
    };
}

impl ArrayQuery {
    pub const NULL: &[u8] = b"\0\x01\xff\xff\xff\xff";

    pub fn wire(values: &[&[u8]], trailing: &[u8]) -> Vec<u8> {
        let length =
            20 + values.iter().map(|value| 4 + value.len()).sum::<usize>() + trailing.len();
        let mut bytes = Vec::with_capacity(6 + length);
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

pub const OVERSIZED: &str = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

cartel_pg::pg_database! {
    #[catalog(Bind,)]
    pub struct Bindings;
}

pub struct Bounded;

impl Instance for Bounded {
    type Queries = Bindings;
    type Policy = RoundRobin;
    type Installation = Side;
    const MIN_REQUEST_BYTES: usize = 513;
}

pub struct Bind;
pub struct CountedBind;

impl schema::TypedQuery for CountedBind {
    type Params<'p> = (&'p Cell<usize>, &'p Cell<usize>);
    type Row = MixedRow;
    type Result = result::Rows;
    const STATEMENT_NAME: &str = "count_projection";
    const SQL: &str = "SELECT 1";
    const BIND: schema::Bind<'static, Self> =
        schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
}

impl<'p> Parameters<CountedBind> for (&'p Cell<usize>, &'p Cell<usize>) {
    type Values<'a>
        = ()
    where
        Self: 'a;

    fn bind((calls, ordinal): &Self) {
        calls.set(calls.get() + 1);
        ordinal.set(calls.get());
    }
}

impl schema::TypedQuery for Bind {
    type Params<'p> = (i32, &'p str, &'p [&'p str]);
    type Row = ();
    type Result = result::Command;
    const STATEMENT_NAME: &str = "bind";
    const SQL: &str = "INSERT INTO bindings VALUES ($1, $2, $3)";
    const PARAM_OIDS: &[u32] = &[23, 25, 1009];
    const BIND: schema::Bind<'static, Self> =
        schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
}

impl<'p> Parameters<Bind> for (i32, &'p str, &'p [&'p str]) {
    type Values<'a>
        = (&'a i32, (&'a str, (&'a [&'p str], ())))
    where
        Self: 'a;

    fn bind(params: &Self) -> Self::Values<'_> {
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
            socket.write_all(&Frame::batch([
                Frame::new(b'2', &[]),
                Frame::new(b'C', command),
                Frame::new(b'Z', b"I"),
            ]))?;
        }
    }
}

#[derive(Debug)]
pub enum RowError {
    Spawn(peer::Spawn),
    Plan(BranchError<cartel_pg::ConfigError, config::Error>),
    Session(String),
    Query(String),
    Unexpected(Result<(), cartel_pg::Error>),
    Finish(peer::Finish),
    Script(Error),
}

impl Database {
    pub fn begin(socket: &peer::Stream<'_>) -> Result<(), Error> {
        Self::start(socket)?;
        postgres::read_empty(socket, b'S')
    }

    pub fn complete(socket: &peer::Stream<'_>, id: i64, name: &[u8]) -> Result<(), peer::Error> {
        socket.write_all(&Frame::batch([
            Frame::new(b'2', &[]),
            Frame::new(b'D', &Self::text(id, name)),
            Frame::new(b'C', b"SELECT 1\0"),
        ]))
    }

    pub fn text(lease: i64, name: &[u8]) -> Vec<u8> {
        Self::fields([&lease.to_be_bytes(), name])
    }

    pub fn mixed(low: i64, middle: i32, active: u8, tags: &[u8], high: i64) -> Vec<u8> {
        Self::fields([
            &low.to_be_bytes(),
            &middle.to_be_bytes(),
            &[active],
            tags,
            &high.to_be_bytes(),
        ])
    }

    fn fields<const N: usize>(fields: [&[u8]; N]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(N as i16).to_be_bytes());
        for value in fields {
            bytes.extend_from_slice(&(value.len() as i32).to_be_bytes());
            bytes.extend_from_slice(value);
        }
        bytes
    }

    pub fn serve_timers(socket: &peer::Stream<'_>, row: &[u8]) -> Result<(), Error> {
        Self::start(socket)?;
        let row = Frame::new(b'D', row).encode();
        let rows = |count, complete: &[u8]| {
            for _ in 0..count {
                socket.write_all(&row)?;
            }
            socket.write_all(complete)
        };
        let one = Frame::new(b'C', b"SELECT 1\0").encode();
        let nine = Frame::new(b'C', b"SELECT 9\0").encode();
        for (count, complete) in [(1, &one), (9, &nine), (9, &nine)] {
            Self::accept(socket)?;
            rows(count, complete)?;
            socket.write_all(startup::IDLE)?;
        }
        Self::accept(socket)?;
        socket.write_all(&Frame::new(b'A', b"\0\0\0\x01next\0ready\0").encode())?;
        rows(1, &one)?;
        socket.write_all(startup::IDLE)?;
        for _ in 0..2 {
            postgres::read_empty(socket, b'S')?;
            socket.write_all(&Frame::header(b'2', 0))?;
            rows(9, &nine)?;
            socket.write_all(&Frame::new(b'E', group::COMMAND_ERROR).encode())?;
            socket.write_all(startup::IDLE)?;
        }
        Ok(())
    }

    pub(crate) fn start(socket: &peer::Stream<'_>) -> Result<(), Error> {
        startup::read(socket)?;
        socket.write_all(startup::AUTHENTICATED)?;
        let [parsed, empty, text, _, _, mixed, _, _, array, ..] = group::CATALOG;
        loop {
            let (tag, body) = socket.frame()?;
            match tag {
                b'P' => socket.write_all(parsed)?,
                b'D' => {
                    let (params, row): (&[u8], &[u8]) = match body.get(1..) {
                        Some(b"bind\0") => (
                            b"t\0\0\0\x12\0\x03\0\0\0\x17\0\0\0\x19\0\0\x03\xf1",
                            b"n\0\0\0\x04",
                        ),
                        Some(b"text\0" | b"recover\0") => (empty, text),
                        Some(b"namearray\0" | b"scalararray\0") => (empty, array),
                        Some(b"RangeQuery.bounds\0") => (
                            b"t\0\0\0\x0e\0\x02\0\0\0\x19\0\0\x0f\x56",
                            const { &group::scalar(3926) },
                        ),
                        _ => (empty, mixed),
                    };
                    socket.write_all(params)?;
                    socket.write_all(row)?;
                }
                b'S' => break,
                _ => return Err(Error::UnexpectedRequest),
            }
        }
        socket.write_all(startup::IDLE)?;
        Ok(())
    }

    pub fn serve(
        socket: &peer::Stream<'_>,
        queries: impl IntoIterator<Item = impl IntoIterator<Item = impl AsRef<[u8]>>>,
    ) -> Result<(), Error> {
        Self::start(socket)?;
        for rows in queries {
            Self::accept(socket)?;
            let mut count = 0;
            for bytes in rows {
                socket.write_all(&Frame::new(b'D', bytes.as_ref()).encode())?;
                count += 1;
            }
            socket.write_all(&Frame::new(b'C', format!("SELECT {count}\0").as_bytes()).encode())?;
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
        socket.write_all(&Frame::header(b'2', 0)).map_err(Error::Io)
    }

    pub const CAPACITY: config::Capacities = config::Capacities {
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
    };

    pub fn rejection(result: Result<(), cartel_pg::Error>) -> Result<Reason, RowError> {
        match result {
            Err(cartel_pg::Error::Protocol(reason)) => Ok(reason),
            other => Err(RowError::Unexpected(other)),
        }
    }

    pub fn rows<Q, G, I, T: Debug, const N: usize>(
        bytes: [&[u8]; N],
        mut check: impl for<'p, 'd> FnMut(usize, Row<'p, 'd, Q::Row>) -> T,
    ) -> Result<([T; N], [usize; 4]), RowError>
    where
        Q: schema::TypedQuery<Result = result::Rows>,
        Self: schema::Contains<(Q, G, I)>,
        for<'p> Q::Params<'p>: Default,
    {
        peer::TcpScript::with(
            |socket| Self::serve(socket, [bytes]),
            |server| {
                let plan = try_plan::<Self>(Self::CAPACITY).map_err(RowError::Plan)?;
                let row = topology::session::<true, _, _, _, _, _>(
                    plan,
                    server.addr(),
                    (1, 1_000),
                    Throughput,
                    |app, _| {
                        let client = app.root_client();
                        let ready = app.drive((), client.wait_ready())?;
                        let (result, counts) = Tracker::measure(|| match ready {
                            Err(error) => Ok(Err(error)),
                            Ok(()) => app.drive((), dope_fiber::fiber!('_ => async move {
                                let mut stream = (N != 1).then(|| Q::stream::<G, I, _, _, _, (), 0, _>(client, Default::default()));
                                let mut storage = MaybeUninit::uninit();
                                let mut output = Guard::<_, N>::new(&mut storage);
                                let values = loop {
                                    let slot = match output.next() {
                                        ControlFlow::Break(full) => break full.into_array(),
                                        ControlFlow::Continue(slot) => slot,
                                    };
                                    let row = match &mut stream {
                                        Some(rows) => rows.next().await?.ok_or(cartel_pg::Error::NotFound)?,
                                        None => client.run_first::<Q, G, I, Row<'_, '_, _>>(Default::default()).await?,
                                    };
                                    let index = slot.as_slice().len();
                                    output = slot.insert(check(index, row));
                                };
                                if let Some(mut rows) = stream {
                                    ::core::assert!(rows.next().await?.is_none(), "extra row");
                                }
                                Ok::<_, reply::Error<'_>>(values)
                            })),
                        });
                        Ok::<_, drive::Error>(result?.map(|value| (value, counts)).map_err(|error| format!("{:?}", Reply::from(&error))))
                    },
                    |outcome| {
                        outcome.map_err(|error| {
                            let message = format!("{:?}, output {:?}", error.cause, error.output);
                            RowError::Session(message)
                        })
                    },
                )?
                .map_err(RowError::Query)?;
                server
                    .finish()
                    .map_err(RowError::Finish)?
                    .map_err(RowError::Script)?;
                Ok(row)
            },
        )
        .map_err(RowError::Spawn)?
    }

    pub const DETACHED_RESPONSES: [&[u8]; 2] = [
        &postgres::SELECT_ONE_IDLE,
        b"D\0\0\0\x0b\0\x01\0\0\0\x011E\0\0\0\x25SERROR\0VERROR\0C23505\0Mduplicate\0\0Z\0\0\0\x05I",
    ];

    /// BEGIN must follow the stream's Sync without waiting for its response.
    pub fn streamed(listener: &mut peer::TcpAcceptor<'_>) -> Result<(), Error> {
        let socket = listener.accept()?;
        socket.prepare()?;
        Self::start(&socket)?;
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
        socket.write_all(&Frame::batch([
            Frame::new(b'E', group::COMMAND_ERROR),
            Frame::new(b'Z', b"I"),
            Frame::new(b'C', b"BEGIN\0"),
            Frame::new(b'Z', b"T"),
        ]))?;
        postgres::read_empty(&socket, b'S')?;
        socket.write_all(retire::ROLLED_BACK)?;
        socket.read_closed()
    }

    pub fn throttled(listener: &mut peer::TcpAcceptor<'_>) -> Result<(), Error> {
        let socket = listener.session()?;
        for response in [
            &postgres::SELECT_ONE_IDLE,
            retire::BEGUN,
            retire::COMMITTED,
            &postgres::SELECT_ONE_IDLE,
        ] {
            socket.sync(response)?;
        }
        socket.read_closed()
    }

    pub fn unfinished(listener: &mut peer::TcpAcceptor<'_>, rejected: bool) -> Result<(), Error> {
        let socket = listener.session()?;
        socket.sync(retire::BEGUN)?;
        postgres::read_empty(&socket, b'S')?;
        let response = if rejected {
            Frame::new(b'E', group::COMMAND_ERROR)
        } else {
            Frame::new(b'C', b"COMMIT\0")
        };
        socket.write_all(&Frame::batch([
            response,
            Frame::new(b'Z', if rejected { b"E" } else { b"T" }),
        ]))?;
        socket.read_closed()?;
        let socket = listener.session()?;
        socket.recover()?;
        socket.read_closed()
    }

    pub fn ended(
        listener: &mut peer::TcpAcceptor<'_>,
        invalid: bool,
        external: bool,
    ) -> Result<(), Error> {
        let socket = listener.session()?;
        postgres::read_empty(&socket, b'S')?;
        postgres::read_empty(&socket, b'S')?;
        socket.write_all(&Frame::batch([
            Frame::new(b'C', if external { b"BEGIN\0" } else { b"SELECT 1\0" }),
            Frame::new(b'Z', if external { b"T" } else { b"I" }),
            Frame::new(b'C', b"BEGIN\0"),
            Frame::new(b'Z', if invalid { b"I" } else { b"T" }),
        ]))?;
        if !invalid && !external {
            socket.sync(retire::ROLLED_BACK)?;
        }
        socket.read_closed()?;
        let socket = listener.session()?;
        for _ in 0..2 {
            socket.recover()?;
        }
        socket.read_closed()
    }
}
