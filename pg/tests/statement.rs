use cartel_pg::{
    api::sql::{Error, Timeout},
    protocol::{self, Reason},
    reply,
    schema::{self, desc},
};
use common::postgres::startup::Stream as _;
use common::{
    port::{Queries, try_plan},
    postgres::{self, Frame, startup},
    topology,
    wire::{checked::Database, prepare::*},
};
use dope::manifold::timing::Throughput;
use dope_test::harness::peer::TcpScript;
use std::time::Duration;

pub mod common;

#[test]
fn parameter_casts() {
    use schema::{QuerySet as _, TypedQuery as _};
    let wire = Casts::PREPARE.wire();
    let size = u32::from_be_bytes(wire[1..5].try_into().expect("parse length")) as usize;
    assert_eq!(wire[0], b'P');
    assert_eq!(wire[size + 1], b'D');
    let mut payload = wire[5..=size].splitn(3, |byte| *byte == 0);
    assert_eq!(payload.next(), Some(PathsLabels::STATEMENT_NAME.as_bytes()));
    assert_eq!(payload.next(), Some(PathsLabels::SQL.as_bytes()));
    let params = payload.next().expect("parameter description");
    assert_eq!(&params[..2], &10u16.to_be_bytes());
    assert_eq!(
        params[2..],
        [25u32, 20, 20, 20, 20, 20, 20, 20, 20, 20]
            .map(u32::to_be_bytes)
            .as_flattened()[..]
    );
    let sql = PathsLabels::SQL;
    assert_eq!(sql.matches("::ltree").count(), 1);
    for expected in [
        r#"FROM "$1""#,
        r#""$10" <@ $1::ltree"#,
        "+ $10)",
        "E'$1::text $10'::text",
    ] {
        assert!(sql.contains(expected), "{sql}");
    }
}

#[test]
fn probe_precedes_query() {
    assert_eq!(
        LTREE.wire(),
        b"P\0\0\0-__cartel_type_ltree\0SELECT NULL::ltree\0\0\0\
          D\0\0\0\x19S__cartel_type_ltree\0\
          P\0\0\0\x14test\0SELECT 1\0\0\0D\0\0\0\nStest\0S\0\0\0\x04"
    );
}

#[test]
fn probe_keeps_preparation() -> Result<(), topology::Failure> {
    TcpScript::with(
        |socket| {
            socket.prepare()?;
            startup::read(socket)?;
            socket.write_all(startup::AUTHENTICATED)?;
            postgres::read_empty(socket, b'S')?;
            socket.write_all(&Frame::new(b'1', &[]).encode())?;
            socket.write_all(&Frame::new(b't', &[0, 0]).encode())?;
            socket.write_all(&Frame::new(b'T', &Database::description(&[42])).encode())?;
            socket.write_all(startup::IDLE)?;
            socket.read_closed()
        },
        |server| {
            let plan = try_plan::<Set>(Queries::REPLY_CAPACITY).expect("port configuration");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |app| {
                let client = app.root_client();
                assert!(matches!(
                    app.drive(client.wait_ready()).expect("driver"),
                    Err(reply::Error::Driver(cartel_pg::Error::Protocol(
                        Reason::ReadyBeforeDescription
                    )))
                ));
            })?;
            server
                .finish()
                .expect("peer execution")
                .expect("peer protocol");
            Ok(())
        },
    )
    .expect("PostgreSQL peer")
}

#[test]
fn ltree_absent() {
    let payload = Database::description(&[42]);
    assert!(matches!(
        desc::Types::query::<LtreeQuery>(&payload, desc::Registry::default()),
        Err(cartel_pg::Error::Protocol(Reason::LtreeMissing))
    ));
}

#[test]
fn duplicate_name_rejects() {
    assert!(matches!(
        <(Duplicates, ()) as schema::groups::List>::LAYOUT,
        Err(protocol::encode::Error::DuplicateStatement {
            first: protocol::encode::Position { group: 0, query: 0 },
            second: protocol::encode::Position { group: 0, query: 1 },
        })
    ));
}

#[test]
fn startup_timeout() {
    use cartel_pg::{
        Identifier,
        port::{Port, config::Config},
    };

    let login = || Queries::try_config().expect("credentials");
    let delay = Timeout::new(Duration::from_millis(321)).expect("statement timeout");
    let prefix = b"\0\x03\0\0user\0user\0database\0database\0application_name\0cartel-pg\0client_encoding\0UTF8\0";
    let schema = b"search_path\0\"a\"\"b\",public\0\0";
    for (login, setting) in [
        (login(), b"statement_timeout\x0030000\0".as_slice()),
        (login().stmt_timeout(delay), b"statement_timeout\x00321\0"),
        (
            login().stmt_timeout(Timeout::DISABLED),
            b"statement_timeout\x000\0",
        ),
        (login().stmt_timeout(None), b""),
    ] {
        TcpScript::with(
            |socket| {
                socket.prepare()?;
                let packet = startup::read(socket)?;
                let actual = packet
                    .strip_prefix(prefix.as_slice())
                    .and_then(|tail| tail.strip_suffix(schema.as_slice()));
                assert_eq!(actual, Some(setting));
                socket.write_all(startup::AUTHENTICATED)?;
                postgres::read_empty(socket, b'S')?;
                socket.write_all(startup::IDLE)?;
                socket.read_closed()
            },
            |server| {
                let name = Identifier::try_from(&mut String::from("a\"b")).expect("schema");
                let limits = <Config>::new(Queries::CAPACITY).expect("port capacity");
                let plan = Port::<Queries>::plan(login.search_path(name), limits);
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |rt| {
                    let client = rt.root_client();
                    assert!(matches!(rt.drive(client.wait_ready()), Ok(Ok(()))));
                })
                .expect("driver");
                server.finish().expect("peer").expect("startup packet");
            },
        )
        .expect("listener");
    }
}

#[test]
fn validates_timeout() {
    assert!(Timeout::new(Duration::ZERO).expect("zero disables timeout") == Timeout::DISABLED);
    let short = Duration::from_micros(999);
    assert_eq!(Timeout::new(short).err(), Some(Error::Short(short)));
    assert!(matches!(
        Timeout::new(Duration::from_millis(1)),
        Ok(timeout) if timeout.milliseconds() == 1
    ));
    assert!(matches!(
        Timeout::new(Duration::from_millis(i32::MAX as u64)),
        Ok(timeout) if timeout.milliseconds() == i32::MAX as u32
    ));
    let long = Duration::from_millis(i32::MAX as u64 + 1);
    assert_eq!(Timeout::new(long).err(), Some(Error::Long(long)));
}

#[test]
fn identifier_nul() {
    let mut source = String::from("safe\0truncated");
    let original = (source.as_ptr(), source.capacity());
    assert!(matches!(
        cartel_pg::Identifier::try_from(&mut source),
        Err(cartel_pg::ParseError::Nul { position: 4 })
    ));
    assert_eq!(source, "safe\0truncated");
    assert_eq!((source.as_ptr(), source.capacity()), original);
}

#[test]
fn identifier_empty() {
    let mut source = String::with_capacity(64);
    let original = (source.as_ptr(), source.capacity());
    assert!(matches!(
        cartel_pg::Identifier::try_from(&mut source),
        Err(cartel_pg::ParseError::Empty)
    ));
    assert!(source.is_empty());
    assert_eq!((source.as_ptr(), source.capacity()), original);
}
