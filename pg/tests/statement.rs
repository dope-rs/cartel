use cartel_pg::{
    api::sql::{Error, Timeout},
    port,
    protocol::{self, Reason},
    reply,
    schema::{self, desc},
};
use common::postgres::startup::Stream as _;
use common::{
    port::Queries,
    postgres::{self, Frame, startup},
    topology,
    wire::{checked::Database, prepare::*},
};
use dope::manifold::timing::Throughput;
use dope_test::harness::peer::TcpScript;
use std::time::Duration;

pub mod common;

#[test]
fn probe_is_counted() {
    assert_eq!(LTREE.statements(), 2);
    assert_eq!(
        LTREE.wire(),
        b"P\0\0\0-__cartel_type_ltree\0SELECT NULL::ltree\0\0\0\
          D\0\0\0\x19S__cartel_type_ltree\0\
          P\0\0\0\x14test\0SELECT 1\0\0\0D\0\0\0\nStest\0S\0\0\0\x04"
    );
}

#[test]
fn probe_keeps_preparation() {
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
            let plan = port::Port::<Set>::plan(
                Queries::try_config().expect("database configuration"),
                Queries::try_reply().expect("port configuration"),
            );
            topology::try_run(
                plan,
                server.addr(),
                (1, 1_000),
                Throughput,
                |app| {
                    let client = app.root_client();
                    assert!(matches!(
                        app.drive(client.wait_ready()).expect("driver"),
                        Err(reply::Error::Driver(cartel_pg::Error::Protocol(
                            Reason::ReadyBeforeDescription
                        )))
                    ));
                },
                |native| {
                    native
                        .expect("native runtime")
                        .expect("PostgreSQL installation")
                        .expect("PostgreSQL session")
                },
            )
            .expect("PostgreSQL topology");
            server
                .finish()
                .expect("peer execution")
                .expect("peer protocol");
        },
    )
    .expect("PostgreSQL peer");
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
        schema::groups::try_size::<(Duplicates, ())>(),
        Err(protocol::encode::Error::DuplicateStatement {
            first: protocol::encode::Position { group: 0, query: 0 },
            second: protocol::encode::Position { group: 0, query: 1 },
        })
    ));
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
