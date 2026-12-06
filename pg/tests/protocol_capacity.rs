use cartel_pg::api::results::Row;
use cartel_pg::port::config;
use cartel_pg::{
    port,
    protocol::{self, Codec, Wire, encode},
    reply,
};
use common::{
    port::{Queries, try_plan},
    postgres::Frame,
    topology,
    wire::checked::{Bind, CountedBind, Database, OVERSIZED},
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
        let plan = try_plan::<Bind>(capacity).expect("valid capacity");
        topology::try_run(
            plan,
            ([127, 0, 0, 1], 0).into(),
            (1, 1_000),
            Throughput,
            |runtime| {
                let client = runtime.root_client();
                let failure = runtime.drive(client.begin()).expect("begin driver").err();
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
        let plan = try_plan::<Bind>(capacity).expect("prefix capacity");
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
                            .drive(client.acquire())
                            .expect("frame driver")
                            .ok()
                            .expect("recycled frame");
                        let query = frame.run_all::<CountedBind, _, _>((&calls, &ordinal));
                        assert_eq!(ordinal.get(), target);
                        runtime.drive(query).expect("collection driver").err()
                    } else {
                        runtime
                            .drive(client.run_command::<Bind, _, _, false>((7, "ok", &["x"])))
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
        let plan =
            port::Port::<Bind>::plan(Queries::try_config().expect("database credentials"), config);
        topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
            let client = runtime.root_client();
            runtime
                .drive(client.wait_ready())
                .expect("ready driver")
                .as_ref()
                .map_err(reply::Error::kind)
                .expect("ready");
            let calls = Cell::new(0);
            let single = Cell::new(0);
            let held = client.run_command::<Bind, _, _, false>((7, "held", &[]));
            let blocked = client.run_command::<Bind, _, _, false>((7, "held", &[]));
            assert!(matches!(
                runtime.drive(blocked),
                Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestCapacity)))
            ));
            let fresh = {
                let calls = Cell::new(0);
                let ordinal = Cell::new(0);
                let query = client.run_all::<CountedBind, _, _>((&calls, &ordinal));
                assert_eq!((calls.get(), ordinal.get()), (1, 1));
                query
            };
            let fresh = runtime.drive(fresh).expect("static request driver");
            fresh
                .as_ref()
                .map_err(reply::Error::kind)
                .expect("static request with held frame");
            drop(fresh);
            drop(held);
            let acquired = runtime
                .drive(client.acquire())
                .expect("acquire driver")
                .map_err(|error| format!("{:?}", error.kind()))
                .expect("released writer");
            let query =
                acquired.run_first::<CountedBind, _, _, Option<Row<'_, '_, _>>>((&calls, &single));
            assert_eq!(single.get(), 1);
            assert!(matches!(
                runtime.drive(client.command("\0")),
                Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestCapacity)))
            ));
            let rows = runtime.drive(query).expect("query driver");
            let first = rows
                .as_ref()
                .map_err(reply::Error::kind)
                .expect("fixed request");
            assert!(first.is_none());
            let order = [const { Cell::new(0) }; 13];
            let params = order.each_ref().map(|ordinal| (&calls, ordinal));
            let mut out = MaybeUninit::uninit();
            let failure = runtime
                .drive(client.run_group::<CountedBind, _, _, 13>(params, &mut out))
                .expect("group driver")
                .err()
                .expect("thirteen requests exceed the 512-byte frame");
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
                    .drive(client.run_command::<Bind, _, _, false>((7, text, array)))
                    .expect("bind driver");
                assert_capacity(result.as_ref().err(), expected);
            }
            runtime
                .drive(client.run_command::<Bind, _, _, false>((7, "ok", &["x"])))
                .expect("bind driver")
                .as_ref()
                .map_err(reply::Error::kind)
                .expect("reused request frame");
        })?;
        let wire = server
            .finish()
            .expect("script execution")
            .expect("bind peer");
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
