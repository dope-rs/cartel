use cartel_pg::{
    api::sql::{Error, Timeout},
    protocol::{self, Reason},
    reply,
    schema::{self, QuerySet as _, desc, groups::List},
};
use common::postgres::startup::Stream as _;
use common::{
    port::{Empty, Queries, try_plan},
    postgres::{group, startup},
    topology,
    wire::{checked, prepare::*},
};
use dope::manifold::timing::Throughput;
use dope_fiber::session::Drive as _;
use dope_test::harness::peer::TcpScript;
use std::time::Duration;

pub mod common;

const PROBE: &[u8] = &group::scalar(42);

#[test]
fn parameter_casts() {
    use cartel_pg::sql::Table as _;
    use schema::TypedQuery as _;
    assert_eq!((Paths::TABLE, Paths::PRIMARY_KEY), ("$1", r#""$10",id"#));
    assert_eq!(PathsLabels::STATEMENT_NAME, "Paths.labels");
    assert_eq!(
        PathsLabels::SQL,
        "SELECT E'$1::text $10'::text FROM \"$1\" AS q0 WHERE \
         ((q0.\"$10\" <@ $1::ltree) AND q0.\"id\" = \
         (((((((($2 + $3) + $4) + $5) + $6) + $7) + $8) + $9) + $10))"
    );
    let oids = [25u32, 20, 20, 20, 20, 20, 20, 20, 20, 20].map(u32::to_be_bytes);
    let frames = [
        b"P\0\0\0\xd2Paths.labels\0".as_slice(),
        PathsLabels::SQL.as_bytes(),
        b"\0\0\n",
        oids.as_flattened(),
        b"D\0\0\0\x12SPaths.labels\0S\0\0\0\x04",
    ];
    assert!(frames.into_iter().flatten().eq(Casts::PREPARE.wire()));
}

#[test]
fn probe_precedes_query() {
    assert_eq!(Empty::PREPARE.wire(), b"S\0\0\0\x04");
    assert_eq!(
        Set::PREPARE.wire(),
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
            let [parsed, empty, ..] = group::CATALOG;
            socket.sync(parsed)?;
            socket.write_all(empty)?;
            socket.write_all(PROBE)?;
            socket.write_all(startup::IDLE)?;
            socket.read_closed()
        },
        |server| {
            let plan = try_plan::<Set>(Queries::REPLY_CAPACITY).expect("port configuration");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |app| {
                let client = app.root_client();
                assert!(matches!(
                    app.drive((), client.wait_ready()).expect("driver"),
                    Err(reply::Error::Driver(cartel_pg::Error::Protocol(
                        Reason::ReadyBeforeDescription
                    )))
                ));
            })?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("PostgreSQL peer")
}

#[test]
fn ltree_absent() {
    use cartel_pg::Error::{ColumnCount, Protocol, QueryMetadata};
    use desc::Count::{Mismatch, Negative, Truncated};

    let query = <(checked::TextQuery, (checked::Empty, (LtreeQuery, ()))) as List>::validate;
    let types = desc::Registry::default();
    assert!(matches!(
        query(2, &[0], types),
        Err(ColumnCount(Truncated { actual: 1 }))
    ));
    assert!(matches!(
        query(2, &[255, 255], types),
        Err(ColumnCount(Negative { actual: -1 }))
    ));
    assert!(matches!(
        query(2, &[0, 2], types),
        Err(ColumnCount(Mismatch {
            actual: 2,
            expected: 1
        }))
    ));
    assert!(matches!(
        query(2, &PROBE[5..], types),
        Err(Protocol(Reason::LtreeMissing))
    ));
    assert!(matches!(query(3, &[], types), Err(QueryMetadata)));
}

#[test]
fn duplicate_name_rejects() {
    use protocol::encode::{Error::DuplicateStatement, Position};
    for (layout, group, query) in [
        (<(Duplicates, ()) as List>::LAYOUT, 0, 1),
        (
            <(LtreeQuery, (checked::Empty, (LtreeQuery, ()))) as List>::LAYOUT,
            2,
            0,
        ),
    ] {
        assert_eq!(
            layout.err(),
            Some(DuplicateStatement {
                first: Position { group: 0, query: 0 },
                second: Position { group, query },
            })
        );
    }
}

#[test]
fn startup_timeout() {
    use cartel_pg::port::{Port, config::Config};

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
                socket.sync(startup::IDLE)?;
                socket.read_closed()
            },
            |server| {
                let login = login.try_schema(String::from("a\"b")).expect("schema");
                let limits = <Config>::new(Queries::CAPACITY).expect("port capacity");
                let plan = Port::<Empty>::plan(login, limits);
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |rt| {
                    Queries::try_ready(rt).expect("PostgreSQL ready");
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
fn rejects_identifiers() {
    use cartel_pg::{Identifier, ParseError};

    for (text, error) in [
        ("safe\0truncated", ParseError::Nul { position: 4 }),
        ("", ParseError::Empty),
    ] {
        let mut source = String::with_capacity(64);
        source.push_str(text);
        let original = (source.as_ptr(), source.capacity());
        let login = Queries::try_config().expect("credentials");
        assert_eq!(login.try_schema(&source).err(), Some(error));
        assert_eq!(Identifier::try_from(&mut source).err(), Some(error));
        assert_eq!(source, text);
        assert_eq!((source.as_ptr(), source.capacity()), original);
    }
}
