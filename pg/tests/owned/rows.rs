use crate::common::Probe as _;
use crate::common::wire::checked::{
    ArrayQuery, Database, MixedRow, MixedRowAllRows, RangeQuery, RangeQueryBounds, RecoverQuery,
    RowError, TextQuery, TextRow,
};
use crate::common::{
    external::runtime::Operation,
    port::{Queries, try_plan},
};
use crate::common::{postgres::Frame, topology};
use cartel_pg::{
    Error::Protocol,
    api::{
        ExtractAll,
        results::{CollectError, Collection, Row, owned::Value},
        traits::Stream as _,
    },
    protocol::{Reason, Utf8, Wire, encode},
    reply::Error::Decode,
    schema::{Bind, TypedQuery as _, array::Element as _},
    sql::Cursor as _,
};
use dope::manifold::timing::Throughput;
use dope_fiber::{session::Drive as _, task::Task};
use dope_test::alloc::Tracker;
use dope_test::harness::peer::TcpScript;
use dope_test::turn;
use std::pin::pin;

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
    let body = Wire::try_new(&[]).expect("empty body");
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
                    &[body.as_slice()][..],
                    &[body.as_slice(); 2][..],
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
                assert!(matches!(
                    app.drive((), cursor.finish()),
                    Ok(Err(Decode(Protocol(Reason::ColumnBytes { column: 4, .. }))))
                ));
                let unread = ArrayQuery::<false>::cursor(client, ());
                assert!(matches!(
                    app.drive((), unread.finish()),
                    Ok(Err(Decode(Protocol(Reason::ArrayTextUtf8 { .. }))))
                ));
                let held = client.command("SELECT 1");
                let mut query = pin!(Task::new(MixedRow::all_rows(client)));
                let blocked = app.drive((), turn::TEST.poll_once(query.as_mut()));
                assert!(blocked.expect("frame pressure").is_none());
                drop(held);
                let rows =
                    Tracker::no_alloc(|| app.drive((), query.as_mut()).expect("driver query"))
                        .map_err(Operation::from)
                        .expect("query rows");
                let (usage, values) = rows.view();
                assert_eq!((usage.values(), usage.bytes().get()), (2, total));
                assert_eq!(total - 2 * Collection::<MixedRow>::ROW_OVERHEAD, 6);
                Tracker::no_alloc(|| {
                    let values = values.map(|row| {
                        let row = row.expect("decoded row");
                        (row.low, row.middle, row.active, row.tags, row.high)
                    });
                    assert!(values.eq([(3, 4, false, "[]", 5), (7, 8, true, "{}", 9)]));
                });
                let (_, values) = rows.collect::<2, 0>([]).expect("collected rows");
                assert!(
                    matches!(values.as_slice(), [first, last] if first.low == 3 && last.low == 7)
                );
                drop(values);
                Tracker::no_alloc(|| rows.validate()).expect("validated rows");
                let bad = app.drive((), MixedRow::all_rows(client)).expect("driver");
                assert!(matches!(
                    bad.map_err(Operation::from)
                        .expect("rows")
                        .collect::<0, 0>([]),
                    Err(CollectError::Decode(Protocol(Reason::ColumnCount {
                        actual: 0,
                        expected: 5
                    })))
                ));
                let owned = app
                    .drive(
                        (),
                        MixedRowAllRows::run::<_, _, _, _, _, ExtractAll<_>, Value, _>(client, ()),
                    )
                    .expect("driver")
                    .map_err(Operation::from)
                    .expect("owned rows");
                assert_eq!((owned[0].low, owned[1].high), (3, 9));
                for expected in [
                    Ok(Some((1, Some("value")))),
                    Ok(Some((0, None))),
                    Ok(None),
                    Err(()),
                ] {
                    let query = client
                        .run_first::<ArrayQuery<true>, _, _, Option<Row<'_, '_, _, true>>>(());
                    let row = app
                        .drive((), query)
                        .expect("driver scalar")
                        .map_err(Operation::from)
                        .expect("scalar query")
                        .expect("scalar row");
                    let Ok(expected) = expected else {
                        for error in [row.decode().err(), row.into_owned().err()] {
                            assert!(
                                matches!(error, Some(Protocol(Reason::RowTrailing { actual }))
                                if actual.get() == 1)
                            );
                        }
                        continue;
                    };
                    let view = row.decode().expect("scalar decode");
                    assert_eq!(view.map(|array| array.len()), expected.map(|value| value.0));
                    if let Some(expected) = expected {
                        let owned = row.into_owned().expect("owned scalar").expect("value");
                        assert_eq!((owned.len(), owned.first().map(String::as_str)), expected);
                    } else {
                        row.validate().expect("null scalar");
                    }
                }
                let short = Reason::RowTruncated {
                    actual: body.length(),
                };
                for expected in [
                    Reason::ColumnCount {
                        actual: 0,
                        expected: 2,
                    },
                    short,
                ] {
                    let row = Tracker::no_alloc(|| {
                        app.drive((), client.run_first::<TextQuery, _, _, Row<'_, '_, _>>(()))
                    })
                    .expect("driver tiny row")
                    .map_err(Operation::from)
                    .expect("tiny row");
                    assert!(matches!(row.validate(), Err(Protocol(reason)) if reason == expected));
                }
                let rows = app
                    .drive((), MixedRow::all_rows(client))
                    .expect("driver")
                    .map_err(Operation::from)
                    .expect("headers");
                let (usage, values) = rows.view();
                assert_eq!((usage.values(), usage.bytes().get()), (2, 0));
                assert!(
                    values
                        .map(|row| matches!(row, Err(Protocol(reason)) if reason == short))
                        .eq([true; 2])
                );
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
            let header = Frame::header(b'D', 0).len();
            let mut caps = Database::CAPACITY;
            caps.responses.bytes = caps.responses.frame_bytes - header;
            let plan = try_plan::<Database>(caps).expect("bounded PostgreSQL config");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |app| {
                let client = Queries::try_ready(app).expect("PostgreSQL ready");
                let (rows, receive) = Tracker::measure(|| {
                    let query = TextQuery::run::<_, _, _, _, _, ExtractAll<_>, (), _>(client, ());
                    app.drive((), query).expect("driver query")
                });
                let rows = rows.map_err(Operation::from).expect("query rows");
                assert!(receive[1] >= receive[3] + first.len() + second.len() + 2 * header);
                let borrowed = {
                    let mut views = rows.iter();
                    assert!(matches!(views.next(), Some(Ok(row)) if row.name == "first"));
                    views.next().expect("second row").err()
                };
                let (result, counts) = Tracker::measure(|| rows.into_owned());
                for error in [borrowed, result.err()] {
                    assert!(
                        matches!(error, Some(Protocol(Reason::RowTrailing { actual }))
                        if actual.get() == 1)
                    );
                }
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
    use std::ops::Bound::{Excluded, Included};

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
            let range = cartel_pg::Range::Bounds(Included(1), Excluded(5));
            let error = app.drive((), RangeQuery::bounds(client, &label, range))
                .expect("driver").err().expect("bounded frame");
            assert!(matches!(error.as_driver(), Some(cartel_pg::Error::Request(
                encode::Error::Capacity { required, capacity: 3 }
            )) if required.get() == 8));
            let rows = app.drive((), RangeQuery::bounds(client, &label, cartel_pg::Range::Empty)).expect("driver").map_err(Operation::from).expect("ranges");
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
    let text = "sixteen ascii in+여름 then an ascii tail";
    let good = Database::text(i64::MIN, text.as_bytes());
    let missing = &[0, 2, 0, 0, 0, 7, 0, 0];
    let rows: [&[u8]; _] = [&good, missing, &utf8, &width, &null, &count, &tail, short];
    Database::rows::<TextQuery, _, _, _>(rows, |index, row| {
        if index == 0 {
            let view = Tracker::no_alloc(|| row.decode()).expect("decoded row");
            assert_eq!((view.lease, view.name), (i64::MIN, text));
            return Ok(());
        }
        let result = if index == 5 {
            row.validate()
        } else {
            row.decode().map(drop)
        };
        let reason = Database::rejection(result)?;
        let expected = match (index, reason) {
            (
                1 | 7,
                Reason::ColumnBytes {
                    column,
                    actual,
                    required,
                },
            ) => {
                let widths = if index == 1 { (0, 2, 7) } else { (1, 3, 4) };
                (column, actual.get(), required.get()) == widths
            }
            (
                2,
                Reason::TextUtf8 {
                    column: 1,
                    valid,
                    error: Utf8::One,
                },
            ) => valid.get() == 17,
            (3, Reason::ColumnWidth { column: 0, .. })
            | (4, Reason::ColumnNull { column: 1 })
            | (
                5,
                Reason::ColumnCount {
                    actual: 1,
                    expected: 2,
                },
            ) => true,
            (6, Reason::RowTrailing { actual }) => actual.get() == 1,
            _ => false,
        };
        assert!(expected, "row {index} {reason:?}");
        Ok(())
    })?;
    Ok(())
}

#[test]
fn manual_error_recovers() -> Result<(), RowError> {
    let bytes = b"\0\x02\0\0\0\x01x\0\0\0\x02ok";
    Database::rows::<RecoverQuery, _, _, 1>([bytes], |_, row| {
        assert_eq!(row.decode().expect("row"), (true, "ok"));
        Ok(())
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
    Database::rows::<MixedRowAllRows, _, _, _>(rows, |index, row| {
        if index == 0 {
            let view = Tracker::no_alloc(|| row.decode()).expect("mixed scalar fields");
            assert_eq!(
                (view.low, view.middle, view.active, view.tags, view.high),
                (i64::MIN, i32::MIN, true, "[\"여름\"]", i64::MAX)
            );
        } else {
            let reason = Database::rejection(row.validate())?;
            let expected = match (index, reason) {
                (1, Reason::ColumnWidth { column: 1, .. })
                | (
                    2,
                    Reason::Bool {
                        column: 2,
                        actual: 2,
                    },
                )
                | (
                    3,
                    Reason::JsonVersion {
                        column: 3,
                        actual: 2,
                    },
                ) => true,
                (
                    4,
                    Reason::JsonUtf8 {
                        column: 3,
                        valid,
                        error: Utf8::One,
                    },
                ) => valid.get() == 1,
                _ => false,
            };
            assert!(expected, "row {index} {reason:?}");
        }
        Ok(())
    })?;
    Ok(())
}

#[test]
fn json_ownership() -> Result<(), RowError> {
    let bytes = Database::mixed(3, 4, 1, b"\x01[]", 5);
    for (input, allowed) in [
        (bytes.as_slice(), Some(0)),
        (&bytes, Some(1)),
        (&bytes[..bytes.len() - 1], None),
    ] {
        let total = Database::rows::<MixedRowAllRows, _, _, 1>([input], |_, row| {
            let (result, usage) = Tracker::usage(|| match allowed {
                Some(n) => Tracker::fail_after(n, || row.into_owned()),
                None => row.into_owned(),
            });
            assert_eq!(usage, if allowed == Some(0) { (0, 0) } else { (1, 2) });
            match allowed {
                Some(0) => assert!(matches!(
                    result,
                    Err(cartel_pg::Error::Allocation(o3::alloc::Error::Exhausted))
                )),
                Some(_) => {
                    let row = result.expect("owned JSON row");
                    assert_eq!(row.tags.as_ref(), "[]");
                    assert_eq!(Tracker::measure(|| drop(row)).1, [0, 0, 1, 2]);
                }
                None => assert!(matches!(
                    result,
                    Err(Protocol(Reason::ColumnBytes { column: 4, actual, required }))
                        if actual.get() == 7 && required.get() == 8
                )),
            }
            Ok(())
        })?;
        if allowed.is_none() {
            assert_eq!(&total[..2], &total[2..]);
        }
    }
    let mut json = None;
    Database::rows::<MixedRowAllRows, _, _, 1>([&bytes], |_, row| {
        let original = row.decode().expect("row").tags.as_ptr();
        let model = Tracker::no_alloc(|| row.try_retain()).expect("retained");
        let tags = model.tags;
        assert_eq!(tags.as_ptr(), original);
        assert_eq!(tags.as_ref(), "[]");
        json = Some(tags.try_owned().map_err(|(_, error)| error).expect("owned"));
        Ok(())
    })?;
    assert_eq!(json.expect("retained past shutdown").as_ref(), "[]");
    Ok(())
}

#[test]
fn array_progress() -> Result<(), RowError> {
    let mut bytes = Wire::try_new(&[
        0, 0, 0, 4, 255, 255, 255, 255, 0, 0, 0, 8, 128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0xe2,
        0x82, 0xac, 9,
    ])
    .expect("bounded array");
    assert_eq!(i32::__read(&mut bytes).expect("array i32"), -1);
    assert_eq!(i64::__read(&mut bytes).expect("array i64"), i64::MIN);
    assert_eq!(<&str>::__read(&mut bytes).expect("array text"), "€");
    assert_eq!(bytes.as_slice(), &[9]);
    assert!(matches!(
        ArrayQuery::rejection::<i32>(&[0, 0, 0], &[0, 0, 0])?,
        Reason::ArrayLength { .. }
    ));
    assert!(matches!(
        ArrayQuery::rejection::<i32>(&[0x7f, 0xff, 0xff, 0xff, 1, 2], &[1, 2])?,
        Reason::ArrayBytes { actual, required } if actual.get() == 2 && required.get() == i32::MAX as u32
    ));
    assert!(matches!(
        ArrayQuery::rejection::<i32>(&[0, 0, 0, 3, 1, 2, 3, 9], &[9])?,
        Reason::ArrayI32Width { .. }
    ));
    assert!(matches!(
        ArrayQuery::rejection::<i64>(&[0, 0, 0, 4, 1, 2, 3, 4, 9], &[9])?,
        Reason::ArrayI64Width { .. }
    ));
    for (input, at, expected) in [
        (b"\0\0\0\x02a\xff\x09".as_slice(), 1, Utf8::One),
        (
            b"\0\0\0\x200123456789abcdef0123456789abcde\xe2\x09",
            31,
            Utf8::Incomplete,
        ),
    ] {
        assert!(matches!(
            ArrayQuery::rejection::<&str>(input, &[9])?,
            Reason::ArrayTextUtf8 { valid, error } if valid.get() == at && error == expected
        ));
    }
    Ok(())
}

#[test]
fn array_collect() -> Result<(), RowError> {
    use o3::alloc::Error::Exhausted;

    let values = ["", "", "first", "second"];
    let wire = values.map(str::as_bytes);
    let outer = 2 * size_of::<String>();
    let costs = [(0, 0), (1, outer), (2, outer + 5), (3, outer + 11)];
    let one = Wire::try_new(&[9]).expect("one byte").length();
    let tail = Reason::ArrayTrailing { actual: one };
    let utf8 = Reason::ArrayTextUtf8 {
        valid: one,
        error: Utf8::One,
    };
    for (items, suffix, expected, budgets) in [
        (&wire[..0], &[][..], Ok(&values[..0]), &costs[..1]),
        (&wire[..2], &[], Ok(&values[..2]), &costs[1..2]),
        (&wire[..], &[], Ok(&values[..]), &[(3, 2 * outer + 11)]),
        (&wire[..0], &[9], Err(tail), &costs[..1]),
        (&wire[2..], &[9], Err(tail), &costs[..]),
        (
            &[b"first".as_slice(), b"a\xff"],
            &[],
            Err(utf8),
            &costs[..3],
        ),
    ] {
        let bytes = ArrayQuery::wire(items, suffix);
        Database::rows::<ArrayQuery, _, _, 1>([&bytes], |_, row| {
            let array = Tracker::no_alloc(|| row.decode()).expect("array row");
            for &(allowed, size) in budgets {
                let (result, counts) =
                    Tracker::measure(|| Tracker::fail_after(allowed, || array.try_collect()));
                match expected {
                    Ok(values) => {
                        let owned = result.expect("owned array");
                        assert_eq!(owned, values);
                        assert_eq!(counts, [allowed, size, 0, 0]);
                        assert_eq!(Tracker::measure(|| drop(owned)).1, [0, 0, allowed, size]);
                    }
                    Err(reason) => {
                        if allowed + 1 < budgets.len() {
                            assert!(matches!(
                                result,
                                Err(cartel_pg::Error::Allocation(Exhausted))
                            ));
                        } else {
                            assert!(matches!(result, Err(Protocol(error)) if error == reason));
                        }
                        assert_eq!(counts, [allowed, size, allowed, size]);
                    }
                }
            }
            if let Err(reason) = expected {
                let checked = Tracker::fail_after(0, || row.validate());
                assert!(matches!(checked, Err(Protocol(error)) if error == reason));
            }
            Ok(())
        })?;
    }
    Ok(())
}
