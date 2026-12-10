use cartel_pg::api::ExtractAll;
use cartel_pg::api::ExtractFirst;
use cartel_pg::api::results::Row;
use cartel_pg::api::results::owned::Value;
use cartel_pg::schema::TypedQuery as _;
use cartel_pg::{
    Error::Protocol,
    api::{
        results::{CollectError, Collection},
        traits::Stream as _,
    },
    protocol::{Reason, Wire, encode},
    reply::Error::Decode,
    schema::{Bind, array::Element as _},
    sql::Cursor as _,
};
use common::port::{Queries, Reply, try_plan};
use common::topology;
use common::wire::checked::{
    ArrayQuery, Database, MixedRow, MixedRowAllRows, RangeQuery, RangeQueryBounds, RecoverQuery,
    RowError, TextQuery, TextRow,
};
use dope::core::executor::task::Task;
use dope::manifold::timing::Throughput;
use dope_test::alloc::Tracker;
use dope_test::fibers;
use dope_test::harness::peer::TcpScript;
use std::pin::pin;

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn collects_multiple_rows() -> Result<(), topology::Failure> {
    let first = Database::mixed(3, 4, 0, b"\x01[]", 5);
    let second = Database::mixed(7, 8, 1, b"\x01{}", 9);
    let total = first.len() + second.len();
    let mixed = [first.as_slice(), second.as_slice()];
    let value = ArrayQuery::wire(&[b"value"], &[]);
    let empty = ArrayQuery::wire(&[], &[]);
    let invalid = ArrayQuery::wire(&[b"\xff"], &[]);
    let mut trailing = ArrayQuery::NULL.to_vec();
    trailing.push(9);
    TcpScript::with(
        |socket| {
            Database::serve(
                socket,
                [
                    &[mixed[0], &second[..second.len() - 1], mixed[1]][..],
                    &[mixed[0], &second[..second.len() - 1]][..],
                    &[invalid.as_slice()][..],
                    &mixed[..],
                    &[mixed[0], b"\0\0"][..],
                    &mixed[..],
                    &[value.as_slice()][..],
                    &[empty.as_slice()][..],
                    &[ArrayQuery::NULL][..],
                    &[trailing.as_slice()][..],
                    &[b"\0\0".as_slice()][..],
                ],
            )
        },
        |server| {
            let mut caps = Database::CAPACITY;
            caps.responses.items = 2;
            caps.responses.bytes = 65536;
            let plan = try_plan::<Database>(caps).expect("two retained rows");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |app| {
                let client = Queries::try_ready(app).expect("PostgreSQL ready");
                let mut stream = MixedRowAllRows::stream::<_, _, _, _, _, Value, _, _>(client, ());
                assert!(matches!(app.drive((), stream.next()), Ok(Ok(Some(row))) if row.low == 3));
                assert!(
                    matches!(app.drive((), stream.next()), Ok(Err(cartel_pg::reply::Error::Decode(
                    Protocol(Reason::ColumnBytes { column: 4, actual, required })
                ))) if actual.get() == 7 && required.get() == 8)
                );
                drop(stream);
                let mut cursor = MixedRowAllRows::cursor(client, ());
                let first = Tracker::no_alloc(|| app.drive((), cursor.next()));
                assert!(matches!(first, Ok(Ok(Some(row))) if row.tags == "[]"));
                assert!(matches!(app.drive((), cursor.finish()),
                    Ok(Err(Decode(Protocol(Reason::ColumnBytes { column: 4, .. }))))));
                let unread = ArrayQuery::<false>::cursor(client, ());
                assert!(matches!(app.drive((), unread.finish()),
                    Ok(Err(Decode(Protocol(Reason::ArrayTextUtf8 { .. }))))));
                let held = client.command("SELECT 1");
                let mut query = pin!(Task::new(MixedRow::all_rows(client)));
                assert!(
                    app.drive((), fibers::TEST.poll_once(query.as_mut()))
                        .expect("frame pressure")
                        .is_none()
                );
                drop(held);
                let rows = Tracker::no_alloc(|| app.drive((), query.as_mut()).expect("driver query"))
                    .unwrap_or_else(|error| panic!("query rows: {:?}", Reply::from(&error)));
                let (usage, values) = rows.view();
                assert_eq!((usage.values(), usage.bytes().get()), (2, total));
                assert_eq!(total - 2 * Collection::<MixedRow>::ROW_OVERHEAD, 6);
                Tracker::no_alloc(|| {
                    let mut values = values.map(|row| {
                        let row = row.expect("decoded row");
                        (row.low, row.middle, row.active, row.tags, row.high)
                    });
                    assert_eq!(values.next(), Some((3, 4, false, "[]", 5)));
                    assert_eq!(values.next(), Some((7, 8, true, "{}", 9)));
                    assert_eq!(values.next(), None);
                });
                let (_, values) = rows.collect::<2, 0>([]).expect("collected rows");
                assert!(matches!(values.as_slice(), [first, last] if first.low == 3 && last.low == 7));
                drop(values);
                Tracker::no_alloc(|| rows.validate()).expect("validated rows");
                let bad = app.drive((), MixedRow::all_rows(client)).expect("driver");
                assert!(matches!(
                    bad.expect("rows").collect::<0, 0>([]),
                    Err(CollectError::Decode(Protocol(Reason::ColumnCount { actual: 0, expected: 5 })))
                ));
                let owned = app
                    .drive((), MixedRowAllRows::run::<_, _, _, _, _, ExtractAll<_>, Value, _>(client, ()))
                    .expect("driver")
                    .expect("owned rows");
                assert_eq!((owned[0].low, owned[1].high), (3, 9));
                for expected in [
                    Ok(Some((1, Some("value")))),
                    Ok(Some((0, None))),
                    Ok(None),
                    Err(()),
                ] {
                    let row = app
                        .drive((), ArrayQuery::<true>::run::<
                            _, _, _, _, _, ExtractFirst<Option<Row<'_, '_, _, true>>>, (), _,
                        >(client, ()))
                        .expect("driver scalar")
                        .unwrap_or_else(|error| panic!("scalar query: {:?}", Reply::from(&error)))
                        .expect("scalar row");
                    match expected {
                        Ok(expected) => {
                            let view = row.decode().expect("scalar decode");
                            assert_eq!(
                                view.map(|array| array.len()),
                                expected.map(|value| value.0),
                            );
                            let Some(expected) = expected else {
                                row.validate().expect("null scalar");
                                continue;
                            };
                            let owned = row.into_owned().expect("owned scalar").expect("value");
                            assert_eq!((owned.len(), owned.first().map(String::as_str)), expected,);
                        }
                        Err(()) => {
                            for error in [row.decode().err(), row.into_owned().err()] {
                                assert!(matches!(
                                    error,
                                    Some(Protocol(Reason::RowTrailing { actual }))
                                        if actual.get() == 1
                                ));
                            }
                        }
                    }
                }
                let row = Tracker::no_alloc(|| app.drive((), TextQuery::run::<_, _, _, _, _, ExtractFirst<Row<'_, '_, _>>, (), _>(client, ())))
                    .expect("driver tiny row")
                    .unwrap_or_else(|error| panic!("tiny row: {:?}", Reply::from(&error)));
                assert!(matches!(
                    row.validate(),
                    Err(Protocol(reason)) if reason == (Reason::ColumnCount { actual: 0, expected: 2 })
                ));
            })?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("script listener")
}

#[test]
fn owned_batch_failure() -> Result<(), topology::Failure> {
    let first = Database::text(3, b"first");
    let mut second = Database::text(7, b"second");
    second.push(9);
    TcpScript::with(
        |socket| Database::serve(socket, [[first.as_slice(), second.as_slice()]]),
        |server| {
            let plan = try_plan::<Database>(Database::CAPACITY).expect("bounded PostgreSQL config");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |app| {
                let client = Queries::try_ready(app).expect("PostgreSQL ready");
                let (rows, receive) = Tracker::measure(|| {
                    app.drive(
                        (),
                        TextQuery::run::<_, _, _, _, _, ExtractAll<_>, (), _>(client, ()),
                    )
                    .expect("driver query")
                });
                let rows = rows.expect("query rows");
                {
                    let mut views = rows.iter();
                    let first = views.next().expect("first row").expect("decoded row");
                    assert_eq!(first.name, "first");
                    assert!(matches!(
                        views.next(),
                        Some(Err(cartel_pg::Error::Protocol(Reason::RowTrailing { actual })))
                            if actual.get() == 1
                    ));
                }
                let (result, counts) = Tracker::measure(|| rows.into_owned());
                assert!(matches!(
                    result,
                    Err(cartel_pg::Error::Protocol(Reason::RowTrailing {
                        actual
                    })) if actual.get() == 1
                ));
                let bytes = 2 * size_of::<TextRow>() + 11;
                assert_eq!(counts[..2], [3, bytes]);
                assert_eq!(receive[0] + counts[0], receive[2] + counts[2]);
                assert_eq!(receive[1] + counts[1], receive[3] + counts[3]);
            })?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("script listener")
}

#[test]
fn rejects_malformed_ranges() -> Result<(), topology::Failure> {
    let rows: &[&[u8]] = &[
        b"\0\x01\0\0\0\x01\x0a",
        b"\0\x01\0\0\0\x05\x08\xff\xff\xff\xff",
        b"\0\x01\0\0\0\x03\x01xx",
        b"\0\x01\0\0\0\x06\x12\0\0\0\x08x",
    ];
    TcpScript::with(|socket| Database::serve(socket, [rows.iter().copied()]), |server| {
        let caps = Database::CAPACITY;
        let label = "x".repeat(caps.requests.frame_bytes - Bind::<RangeQueryBounds>::size() - 9);
        let plan = try_plan::<RangeQuery>(caps).expect("range catalog");
        topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |app| {
            let client = Queries::try_ready(app).expect("PostgreSQL ready");
            let error = app.drive((), RangeQuery::bounds(client, &label, cartel_pg::Range::new(1..5)))
                .expect("driver").err().expect("bounded frame");
            assert!(matches!(error.as_driver(), Some(cartel_pg::Error::Request(
                encode::Error::Capacity { required, capacity: 3 }
            )) if required.get() == 8));
            let rows = app.drive((), RangeQuery::bounds(client, &label, cartel_pg::Range::Empty)).expect("driver").expect("ranges");
            let mut errors = rows.iter();
            use cartel_pg::Error::Protocol;
            assert!(matches!(errors.next(), Some(Err(Protocol(Reason::RangeFlags {column: 0, actual: 10})))));
            assert!(matches!(errors.next(), Some(Err(Protocol(Reason::RangeBoundWidth {column: 0, upper: true, actual: -1, expected: 8})))));
            assert!(matches!(errors.next(), Some(Err(Protocol(Reason::ColumnWidth {column: 0, actual, expected}))) if actual.get() == 3 && expected.get() == 1));
            assert!(matches!(errors.next(), Some(Err(Protocol(Reason::ColumnBytes {column: 0, actual, required}))) if actual.get() == 1 && required.get() == 8));
        })?;
        server.finish()??;
        Ok(())
    }).expect("range peer")
}

#[test]
fn rejects_malformed_text() -> Result<(), RowError> {
    let mut width = Database::text(3, b"name");
    width[2..6].copy_from_slice(&7i32.to_be_bytes());
    let mut null = Database::text(3, b"");
    null[14..].fill(0xff);
    let mut count = Database::text(3, b"name");
    count[..2].copy_from_slice(&1u16.to_be_bytes());
    let mut tail = Database::text(3, b"name");
    tail.push(0);
    let mut utf8 = Database::text(3, b"seventeen ascii b\xff");
    utf8.push(0);
    let short = &tail[..tail.len() - 2];
    let good = Database::text(
        i64::MIN,
        "sixteen ascii in+여름 then an ascii tail".as_bytes(),
    );
    let missing = &[0, 2, 0, 0, 0, 7, 0, 0];
    let rows: [&[u8]; _] = [&good, missing, &utf8, &width, &null, &count, &tail, short];
    let ([good, missing, utf8, width, null, count, tail, short], _) =
        Database::rows::<TextQuery, _, _, _, _>(rows, |index, row| match index {
            0 => Tracker::no_alloc(|| row.decode()).map(|view| {
                assert_eq!(
                    (view.lease, view.name),
                    (i64::MIN, "sixteen ascii in+여름 then an ascii tail")
                );
            }),
            1 | 2 | 3 | 4 | 6 | 7 => row.decode().map(drop),
            _ => row.validate(),
        })?;
    good.expect("decoded row");
    let reject = Database::rejection;
    for (result, expected) in [(missing, (0, 2, 7)), (short, (1, 3, 4))] {
        assert!(
            matches!(reject(result)?, Reason::ColumnBytes { column, actual, required }
            if (column, actual.get(), required.get()) == expected)
        );
    }
    assert!(matches!(
        reject(utf8)?,
        Reason::TextUtf8 { column: 1, valid, error }
        if valid.get() == 17 && error == cartel_pg::protocol::Utf8::One
    ));
    assert!(matches!(
        reject(width)?,
        Reason::ColumnWidth { column: 0, .. }
    ));
    assert_eq!(reject(null)?, Reason::ColumnNull { column: 1 });
    assert_eq!(
        reject(count)?,
        Reason::ColumnCount {
            actual: 1,
            expected: 2
        }
    );
    assert!(matches!(reject(tail)?, Reason::RowTrailing { actual } if actual.get() == 1));
    Ok(())
}

#[test]
fn manual_error_recovers() -> Result<(), RowError> {
    let bytes = b"\0\x02\0\0\0\x01x\0\0\0\x02ok";
    Database::rows::<RecoverQuery, _, _, _, 1>([bytes], |_, row| {
        assert_eq!(row.decode().expect("row"), (true, "ok"));
    })?;
    Ok(())
}

#[test]
fn retains_mixed_widths() -> Result<(), RowError> {
    let valid = Database::mixed(i64::MIN, i32::MIN, 1, "\x01[\"여름\"]".as_bytes(), i64::MAX);
    let mixed = |mode, tags: &[u8]| Database::mixed(3, 4, mode, tags, 5);
    let mut width = mixed(1, b"\x01[]");
    width[14..18].copy_from_slice(&3i32.to_be_bytes());
    let rows = [
        &valid[..],
        &width,
        &mixed(2, b"\x01[]"),
        &mixed(1, b"\x02[]"),
        &mixed(1, b"\x01[\xff]"),
    ];
    let ([valid, width, boolean, version, utf8], _) =
        Database::rows::<MixedRowAllRows, _, _, _, _>(rows, |index, row| {
            if index != 0 {
                return row.validate();
            }
            Tracker::no_alloc(|| row.decode()).map(|view| {
                assert_eq!(
                    (view.low, view.middle, view.active, view.tags, view.high),
                    (i64::MIN, i32::MIN, true, "[\"여름\"]", i64::MAX)
                );
            })
        })?;
    valid.expect("mixed scalar fields");
    let reject = Database::rejection;
    assert!(matches!(
        reject(width)?,
        Reason::ColumnWidth { column: 1, .. }
    ));
    assert_eq!(
        reject(boolean)?,
        Reason::Bool {
            column: 2,
            actual: 2
        }
    );
    assert_eq!(
        reject(version)?,
        Reason::JsonVersion {
            column: 3,
            actual: 2
        }
    );
    assert!(
        matches!(reject(utf8)?, Reason::JsonUtf8 { column: 3, valid, error }
        if valid.get() == 1 && error == cartel_pg::protocol::Utf8::One)
    );
    Ok(())
}

#[test]
fn owns_json_once() -> Result<(), RowError> {
    let bytes = Database::mixed(3, 4, 1, b"\x01[]", 5);
    for allowed in 0..=1 {
        Database::rows::<MixedRowAllRows, _, _, _, 1>([&bytes], |_, row| {
            let (result, counts) =
                Tracker::measure(|| Tracker::fail_after(allowed, || row.into_owned()));
            if allowed == 0 {
                assert!(matches!(
                    result,
                    Err(cartel_pg::Error::Allocation(o3::alloc::Error::Exhausted))
                ));
                assert_eq!(&counts[..2], &[0, 0]);
            } else {
                let row = result.expect("owned JSON row");
                assert_eq!(row.tags.as_ref(), "[]");
                assert_eq!(&counts[..2], &[1, 2]);
                let ((), counts) = Tracker::measure(|| drop(row));
                assert_eq!(counts, [0, 0, 1, 2]);
            }
        })?;
    }
    let ([()], total) =
        Database::rows::<MixedRowAllRows, _, _, _, 1>([&bytes[..bytes.len() - 1]], |_, row| {
            let (result, bytes) = Tracker::usage(|| row.into_owned());
            assert!(matches!(
                result,
                Err(cartel_pg::Error::Protocol(Reason::ColumnBytes { column: 4, actual, required }))
                    if actual.get() == 7 && required.get() == 8
            ));
            assert_eq!(bytes, (1, 2));
        })?;
    assert_eq!(&total[..2], &total[2..]);
    Ok(())
}

#[test]
fn retains_json_field() -> Result<(), RowError> {
    let bytes = Database::mixed(3, 4, 1, b"\x01[]", 5);
    let ([json], _) = Database::rows::<MixedRowAllRows, _, _, _, 1>([&bytes], |_, row| {
        let original = row.decode().expect("row").tags.as_ptr();
        let model = Tracker::no_alloc(|| row.try_retain()).expect("retained");
        let tags = model.tags;
        assert_eq!(tags.as_ptr(), original);
        assert_eq!(tags.as_ref(), "[]");
        tags.try_owned().map_err(|(_, error)| error).expect("owned")
    })?;
    assert_eq!(json.as_ref(), "[]");
    Ok(())
}

#[test]
fn array_keeps_tail() {
    let mut bytes = Wire::try_new(&[
        0, 0, 0, 4, 255, 255, 255, 255, 0, 0, 0, 8, 128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0xe2,
        0x82, 0xac, 9,
    ])
    .expect("bounded array");
    assert_eq!(i32::__read(&mut bytes).expect("array i32"), -1);
    assert_eq!(i64::__read(&mut bytes).expect("array i64"), i64::MIN);
    assert_eq!(<&str>::__read(&mut bytes).expect("array text"), "€");
    assert_eq!(bytes.as_slice(), &[9]);
}

#[test]
fn array_error_progress() {
    let mut bytes = Wire::try_new(&[0, 0, 0]).expect("bounded array");
    assert!(matches!(
        i32::__read(&mut bytes),
        Err(cartel_pg::Error::Protocol(Reason::ArrayLength { .. }))
    ));
    assert_eq!(bytes.as_slice(), &[0, 0, 0]);
    let mut bytes = Wire::try_new(&[0x7f, 0xff, 0xff, 0xff, 1, 2]).expect("bounded array");
    assert!(matches!(
        i32::__read(&mut bytes),
        Err(cartel_pg::Error::Protocol(Reason::ArrayBytes { actual, required }))
            if actual.get() == 2 && required.get() == i32::MAX as u32
    ));
    assert_eq!(bytes.as_slice(), &[1, 2]);
    let mut bytes = Wire::try_new(&[0, 0, 0, 3, 1, 2, 3, 9]).expect("bounded array");
    assert!(matches!(
        i32::__read(&mut bytes),
        Err(cartel_pg::Error::Protocol(Reason::ArrayI32Width { .. }))
    ));
    assert_eq!(bytes.as_slice(), &[9]);
    let mut bytes = Wire::try_new(&[0, 0, 0, 4, 1, 2, 3, 4, 9]).expect("bounded array");
    assert!(matches!(
        i64::__read(&mut bytes),
        Err(cartel_pg::Error::Protocol(Reason::ArrayI64Width { .. }))
    ));
    assert_eq!(bytes.as_slice(), &[9]);
    let mut bytes = Wire::try_new(&[0, 0, 0, 2, b'a', 0xff, 9]).expect("bounded array");
    assert!(matches!(
        <&str>::__read(&mut bytes),
        Err(cartel_pg::Error::Protocol(Reason::ArrayTextUtf8 { valid, error }))
            if valid.get() == 1 && error == cartel_pg::protocol::Utf8::One
    ));
    assert_eq!(bytes.as_slice(), &[9]);
}

#[test]
fn array_collect_owns() -> Result<(), RowError> {
    for (len, count, bytes) in [(0, 0, 0), (2, 3, 2 * size_of::<String>() + 11)] {
        let values: &[&[u8]] = &[b"first", b"second"];
        let input = ArrayQuery::wire(&values[..len], &[]);
        Database::rows::<ArrayQuery, _, _, _, 1>([&input], |_, row| {
            let array = row.decode().expect("array row");
            let (owned, counts) =
                Tracker::measure(|| Tracker::fail_after(count, || array.try_collect()));
            let owned = owned.expect("owned array");
            assert_eq!(owned, &["first", "second"][..len]);
            assert_eq!(counts, [count, bytes, 0, 0]);
            let ((), counts) = Tracker::measure(|| drop(owned));
            assert_eq!(counts, [0, 0, count, bytes]);
        })?;
    }
    Ok(())
}

#[test]
fn array_collect_fails() -> Result<(), RowError> {
    use cartel_pg::Error::{Allocation, Protocol};
    let outer = 2 * size_of::<String>();
    type Case<'a, 'b, 'c> = (&'a [&'b [u8]], &'c [u8], usize, usize);
    let cases: [Case<'_, '_, '_>; 3] = [
        (&[], &[9], 0, 0),
        (&[b"first", b"second"], &[9], 3, outer + 11),
        (&[b"first", b"a\xff"], &[], 2, outer + 5),
    ];
    for (values, trailing, count, size) in cases {
        let bytes = ArrayQuery::wire(values, trailing);
        Database::rows::<ArrayQuery, _, _, _, 1>([&bytes], |_, row| {
            let array = row.decode().expect("array row");
            if count == 3 {
                for (allows, bytes) in [0, outer, outer + 5].into_iter().enumerate() {
                    let (result, counts) =
                        Tracker::measure(|| Tracker::fail_after(allows, || array.try_collect()));
                    assert!(matches!(
                        result,
                        Err(Allocation(o3::alloc::Error::Exhausted))
                    ));
                    assert_eq!(counts, [allows, bytes, allows, bytes]);
                }
            }
            let (result, counts) =
                Tracker::measure(|| Tracker::fail_after(count, || array.try_collect()));
            for result in [result.map(drop), Tracker::fail_after(0, || row.validate())] {
                assert!(matches!(result, Err(Protocol(reason)) if match reason {
                    Reason::ArrayTrailing { actual } => !trailing.is_empty() && actual.get() == 1,
                    Reason::ArrayTextUtf8 { valid, error } => trailing.is_empty()
                        && valid.get() == 1 && error == cartel_pg::protocol::Utf8::One,
                    _ => false,
                }));
            }
            assert_eq!(counts, [count, size, count, size]);
        })?;
    }
    Ok(())
}
