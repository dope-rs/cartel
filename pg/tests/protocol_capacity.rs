use cartel_pg::{
    api::{ExtractAll, ExtractFirst, ExtractUnit, results::Row},
    port::{self, config},
    protocol::{Reason, encode, frame::Codec},
    reply,
    schema::TypedQuery as _,
};
use common::{
    external::runtime::Operation,
    port::{Queries, try_plan},
    postgres::Frame,
    topology,
    wire::checked::{Bind, Bindings, Bounded, CountedBind, Database, OVERSIZED},
};
use dope::manifold::timing::Throughput;
use dope_fiber::session::Drive as _;
use dope_test::harness::peer::TcpScript;
use o3::buffer;
use std::{cell::Cell, mem::MaybeUninit, num::NonZero};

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
fn header_admits_frame() {
    for (limit, bytes, required) in [
        (12, b"D\0\0\0".as_slice(), 5),
        (12, b"D\0\0\0\x04", 5),
        (12, b"D\0\0\0\x0b", 12),
        (u32::MAX, b"D\xff\xff\xff\xfe", u32::MAX),
    ] {
        assert_eq!(Codec::required(limit, bytes), Ok(required));
    }
    assert_eq!(
        Codec::required(12, b"D\0\0\0\x03"),
        Err((
            Reason::FrameLength {
                declared: 3,
                minimum: 4
            },
            5
        ))
    );
    for (limit, bytes) in [
        (12, b"D\0\0\0\x0c12345678".as_slice()),
        (u32::MAX, b"D\xff\xff\xff\xff"),
    ] {
        assert!(matches!(
            Codec::required(limit, bytes),
            Err((Reason::FrameCapacity { declared, capacity }, 5))
                if declared == limit && capacity.get() == limit
        ));
    }
}

#[test]
fn request_slot_minimum() {
    use dope::{
        core::client::provider::{Cause, Diagnostic},
        manifold::BuildError,
    };

    let plan = try_plan::<Bounded>(Database::CAPACITY).expect("valid pool layout");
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
fn bounds_collected_rows() {
    let mut wire = Frame::batch([
        Frame::new(b'D', &[0, 1, 0xff, 0xff, 0xff, 0xff]),
        Frame::new(b'D', &[0, 1, 0, 0, 0, 0]),
        Frame::new(b'Z', b"I"),
    ]);
    let len = Codec::required(12, &wire).expect("complete first row") as usize;
    let total = wire.len();
    let frame = buffer::raw::Input::from(&mut wire)
        .try_prefix::<{ u32::MAX }>(5, NonZero::new(len).expect("length"))
        .expect("bounded first row");
    let (run, rows) = Codec::rows(12, frame);
    assert_eq!((total - run.left(), rows.get()), (22, 2));
    assert_eq!(run.view().as_slice().first(), Some(&b'D'));
}

#[test]
fn reports_prefix_capacity() -> Result<(), topology::Failure> {
    enum Request {
        Begin,
        Params,
        Fixed(bool),
    }
    use Request::{Begin, Fixed, Params};
    for (request, bytes, expected) in [
        (Begin, 1, (4, 0)),
        (Begin, 5, (1, 0)),
        (Begin, 8, (5, 2)),
        (Begin, 11, (1, 0)),
        (Begin, 13, (2, 1)),
        (Begin, 40, (27, 26)),
        (Begin, 41, (1, 0)),
        (Begin, 45, (4, 3)),
        (Fixed(false), 8, (48, 8)),
        (Params, 16, (12, 11)),
        (Params, 17, (4, 0)),
        (Fixed(true), 47, (48, 47)),
    ] {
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
                if let Begin = request {
                    let failure = runtime
                        .drive((), client.begin())
                        .expect("begin driver")
                        .err();
                    return assert_capacity(failure.as_ref(), expected);
                }
                let calls = Cell::new(0);
                let ordinal = Cell::new(0);
                for attempt in 1..=2 {
                    let failure = if let Fixed(reached) = request {
                        let target = if reached { attempt } else { 0 };
                        let frame = runtime
                            .drive((), client.acquire())
                            .expect("frame driver")
                            .map_err(Operation::from)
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
                .map_err(Operation::from)
                .expect("static request with held frame");
            drop(held);
            let acquired = runtime
                .drive((), client.acquire())
                .expect("acquire driver")
                .map_err(Operation::from)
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
                .map_err(Operation::from)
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
                .map_err(Operation::from)
                .expect("reused request frame");
        })?;
        server.finish()??;
        Ok(())
    })
    .expect("script listener")
}
