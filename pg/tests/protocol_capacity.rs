use cartel_pg::api::ExtractAll;
use cartel_pg::api::ExtractFirst;
use cartel_pg::api::ExtractUnit;
use cartel_pg::api::results::Row;
use cartel_pg::port::config;
use cartel_pg::{
    port,
    protocol::{self, Codec, Wire, encode},
    reply,
    schema::TypedQuery as _,
};
use common::{
    port::{Queries, try_plan},
    postgres::Frame,
    topology,
    wire::checked::{Bind, Bindings, Bounded, CountedBind, Database, OVERSIZED},
};
use dope::manifold::timing::Throughput;
use dope_test::harness::peer::TcpScript;
use std::cell::Cell;
use std::mem::MaybeUninit;

pub mod common;

fn assert_capacity(failure: Option<&reply::Error<'_>>, expected: (usize, usize)) {
    assert!(
        matches!(failure.and_then(reply::Error::as_driver),
            Some(cartel_pg::Error::Request(encode::Error::Capacity { required, capacity }))
                if (required.get(), *capacity) == expected),
        "expected {expected:?}, got {:?}",
        failure.map(reply::Error::kind)
    );
}

#[test]
fn header_rejects_oversize() {
    let wire = Frame::new(b'D', b"12345678").encode();
    assert!(matches!(
        Codec::required(12, &wire),
        Err((protocol::Reason::FrameCapacity { declared: 12, capacity }, 5))
            if capacity.get() == 12
    ));
}

#[test]
fn header_admits_frame() {
    let header = |declared: u32| {
        let [a, b, c, d] = declared.to_be_bytes();
        [b'D', a, b, c, d]
    };
    assert!(matches!(Codec::required(12, b"D\0\0\0"), Ok(5)));
    assert!(matches!(Codec::required(12, &header(4)), Ok(5)));
    assert!(matches!(Codec::required(12, &header(11)), Ok(12)));
    assert!(matches!(
        Codec::required(u32::MAX, &header(u32::MAX - 1)),
        Ok(u32::MAX)
    ));
    assert!(matches!(
        Codec::required(12, &header(3)),
        Err((
            protocol::Reason::FrameLength {
                declared: 3,
                minimum: 4
            },
            5
        ))
    ));
    assert!(matches!(
        Codec::required(u32::MAX, &header(u32::MAX)),
        Err((protocol::Reason::FrameCapacity { declared: u32::MAX, capacity }, 5))
            if capacity.get() == u32::MAX
    ));
}

#[test]
fn request_slot_minimum() {
    use dope::{
        core::client::provider::{Cause, Diagnostic},
        manifold::BuildError,
    };

    let mut caps = Database::CAPACITY;
    caps.requests.frame_bytes = 512;
    let plan = try_plan::<Bounded>(caps).expect("valid pool layout");
    let mut scope = topology::Scope::<_, ()>::default();
    let outcome = scope.session::<false, _, _>(
        plan,
        ([127, 0, 0, 1], 0).into(),
        (1, 1_000),
        Throughput,
        |_, _| Ok(()),
    );
    let result = outcome.as_ref().map_err(|failure| failure.diagnostic());
    assert!(matches!(
        result,
        Err(Diagnostic {
            cause: Cause::Build(topology::Error::Install(BuildError::Factory(
                port::Build::RequestFrame {
                    minimum: 513,
                    actual: 512
                },
            ))),
            ..
        })
    ));
}

#[test]
fn begin_capacity() -> Result<(), topology::Failure> {
    for (bytes, expected) in [
        (1, (4, 0)),
        (5, (1, 0)),
        (8, (5, 2)),
        (11, (1, 0)),
        (13, (2, 1)),
        (40, (27, 26)),
        (41, (1, 0)),
        (45, (4, 3)),
    ] {
        let mut capacity = Database::CAPACITY;
        capacity.requests.frame_bytes = bytes;
        let plan = try_plan::<Bindings>(capacity).expect("valid capacity");
        topology::try_run(
            plan,
            ([127, 0, 0, 1], 0).into(),
            (1, 1_000),
            Throughput,
            |runtime| {
                let client = runtime.root_client();
                let failure = runtime
                    .drive((), client.begin())
                    .expect("begin driver")
                    .err();
                assert_capacity(failure.as_ref(), expected);
            },
        )?;
    }
    Ok(())
}

#[test]
fn bounds_collected_rows() {
    let first = Frame::new(b'D', &[0, 1, 0xff, 0xff, 0xff, 0xff]).encode();
    let second = Frame::new(b'D', &[0, 1, 0, 0, 0, 0]).encode();
    for suffix in [
        &b"Z\0\0\0\x05I"[..],
        b"D\0",
        b"D\0\0\0\x0a\0",
        b"D\0\0\0\x03",
        b"D\0\0\0\x0c",
    ] {
        let wire = [first.as_slice(), second.as_slice(), suffix].concat();
        let len = Codec::required(12, &wire).expect("complete first row") as usize;
        let tail = Wire::try_new(&wire[len..]).expect("bounded remaining wire");
        let (left, rows) = Codec::rows(12, tail);
        assert_eq!((wire.len() - left, rows.get()), (22, 2));
    }
}

#[test]
fn reports_prefix_capacity() -> Result<(), topology::Failure> {
    let cases = [
        (8, Some(false), (48, 8)),
        (16, None, (12, 11)),
        (17, None, (4, 0)),
        (47, Some(true), (48, 47)),
    ];
    for (bytes, project, expected) in cases {
        let mut capacity = Database::CAPACITY;
        capacity.requests.frame_bytes = bytes;
        let plan = try_plan::<Bindings>(capacity).expect("prefix capacity");
        topology::try_run(
            plan,
            ([127, 0, 0, 1], 0).into(),
            (1, 1_000),
            Throughput,
            |runtime| {
                let client = runtime.root_client();
                let calls = Cell::new(0);
                let ordinal = Cell::new(0);
                for attempt in 1..=2 {
                    let failure = if let Some(reached) = project {
                        let target = if reached { attempt } else { 0 };
                        let frame = runtime
                            .drive((), client.acquire())
                            .expect("frame driver")
                            .expect("recycled frame");
                        let query = CountedBind::run::<_, _, _, _, _, ExtractAll<_>, (), _>(
                            frame,
                            (&calls, &ordinal),
                        );
                        assert_eq!(ordinal.get(), target);
                        runtime.drive((), query).expect("collection driver").err()
                    } else {
                        runtime
                            .drive(
                                (),
                                Bind::run::<_, _, _, _, _, ExtractUnit, (), _>(
                                    client,
                                    (7, "ok", &["x"]),
                                ),
                            )
                            .expect("prefix driver")
                            .err()
                    };
                    assert_capacity(failure.as_ref(), expected);
                }
            },
        )?;
    }
    Ok(())
}

#[test]
fn bind_failures_recover() -> Result<(), topology::Failure> {
    TcpScript::with(Bind::serve, |server| {
        let config = <config::Config>::new(Database::CAPACITY)
            .and_then(|config| config.with_groups(Queries::MIN_GROUPS))
            .expect("one request frame and group");
        let plan = port::Port::<Bindings>::plan(
            Queries::try_config().expect("database credentials"),
            config,
        );
        topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
            let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
            let calls = Cell::new(0);
            let single = Cell::new(0);
            let held = Bind::run::<_, _, _, _, _, ExtractUnit, (), _>(client, (7, "held", &[]));
            let blocked = Bind::run::<_, _, _, _, _, ExtractUnit, (), _>(client, (7, "held", &[]));
            assert!(matches!(
                runtime.drive((), blocked),
                Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestCapacity)))
            ));
            let fresh = {
                let calls = Cell::new(0);
                let ordinal = Cell::new(0);
                let query = CountedBind::run::<_, _, _, _, _, ExtractAll<_>, (), _>(
                    client,
                    (&calls, &ordinal),
                );
                assert_eq!((calls.get(), ordinal.get()), (1, 1));
                query
            };
            runtime
                .drive((), fresh)
                .expect("static request driver")
                .expect("static request with held frame");
            drop(held);
            let acquired = runtime
                .drive((), client.acquire())
                .expect("acquire driver")
                .expect("released writer");
            let query =
                CountedBind::run::<_, _, _, _, _, ExtractFirst<Option<Row<'_, '_, _>>>, (), _>(
                    acquired,
                    (&calls, &single),
                );
            assert_eq!(single.get(), 1);
            assert!(matches!(
                runtime.drive((), client.command("\0")),
                Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestCapacity)))
            ));
            let first = runtime
                .drive((), query)
                .expect("query driver")
                .expect("fixed request");
            assert!(first.is_none());
            let order = [const { Cell::new(0) }; 13];
            let params = order.each_ref().map(|ordinal| (&calls, ordinal));
            let mut out = MaybeUninit::uninit();
            let failure = runtime
                .drive(
                    (),
                    client.run_group::<CountedBind, _, _, 13>(params, &mut out),
                )
                .expect("group driver")
                .err().expect("thirteen requests exceed the 512-byte frame");
            assert_capacity(failure.cause(), (564, 512));
            assert_eq!(
                order.map(Cell::into_inner),
                [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 0]
            );
            for (text, array, expected) in [
                (OVERSIZED, &["x"][..], (512, 483)),
                ("ok", &["kept", OVERSIZED][..], (512, 445)),
                (&OVERSIZED[..456], &[][..], (4, 3)),
            ] {
                let result = runtime
                    .drive(
                        (),
                        Bind::run::<_, _, _, _, _, ExtractUnit, (), _>(client, (7, text, array)),
                    )
                    .expect("bind driver");
                assert_capacity(result.as_ref().err(), expected);
            }
            runtime
                .drive(
                    (),
                    Bind::run::<_, _, _, _, _, ExtractUnit, (), _>(client, (7, "ok", &["x"])),
                )
                .expect("bind driver")
                .expect("reused request frame");
        })?;
        let wire = server.finish()??;
        assert_eq!(
            wire,
            [
                &b"\0count_projection\0\0\x01\0\x01\0\0\0\x01\0\x01"[..],
                &b"\0count_projection\0\0\x01\0\x01\0\0\0\x01\0\x01"[..],
                Bind::BODY
            ]
        );
        Ok(())
    })
    .expect("script listener")
}
