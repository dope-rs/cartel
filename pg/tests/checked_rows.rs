use cartel_pg::api::results::Row;
use cartel_pg::port::config;
use cartel_pg::{
    port,
    protocol::{Reason, Wire},
    schema::array::Element as _,
};
use common::port::Reply;
use common::topology;
use common::wire::checked::{ArrayQuery, Database, MixedRow, MixedRowAllRows, TextQuery, TextRow};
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
fn retains_source() {
    let bytes = Database::text(i64::MIN, "여름".as_bytes());
    Database::with_row::<TextQuery, _, _>(
        &bytes,
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                let (view, count) = Tracker::count(|| row.decode());
                let view = view.expect("decoded row");
                assert_eq!(count, 0);
                assert_eq!(view.lease, i64::MIN);
                assert_eq!(view.name, "여름");
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
}

#[test]
fn collects_multiple_rows() {
    let first = Database::mixed(3, 4, 0, b"\x01[]", 5);
    let second = Database::mixed(7, 8, 1, b"\x01{}", 9);
    let total = first.len() + second.len();
    let value = ArrayQuery::wire(&[b"value"], &[]);
    let empty = ArrayQuery::wire(&[], &[]);
    let mut trailing = ArrayQuery::NULL.to_vec();
    trailing.push(9);
    TcpScript::with(
        |socket| {
            Database::serve(
                socket,
                [
                    &[first.as_slice(), second.as_slice()][..],
                    &[value.as_slice()][..],
                    &[empty.as_slice()][..],
                    &[ArrayQuery::NULL][..],
                    &[trailing.as_slice()][..],
                    &[b"\0\0".as_slice()][..],
                ]
                .map(|rows| rows.iter().copied()),
            )
        },
        |server| {
            let login = cartel_pg::Config::new("user".into(), "password".into(), "database".into())
                .expect("database credentials");
            let mut caps = Database::config()
                .expect("bounded PostgreSQL config")
                .capacities();
            caps.responses.items = 2;
            caps.responses.bytes = 65536;
            let config = config::Config::new(caps).expect("two retained rows");
            let plan = port::Port::<Database>::plan(login, config);
            topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|app| {
                let client = app.root_client();
                app.drive(client.wait_ready())
                    .expect("driver ready")
                    .ok()
                    .expect("PostgreSQL ready");
                let held = client.command("SELECT 1");
                let mut query = pin!(Task::new(
                    MixedRow::all_rows(client)
                ));
                assert!(
                    app.drive(fibers::TEST.poll_once(query.as_mut()))
                        .expect("frame pressure")
                        .is_none()
                );
                drop(held);
                let (rows, allocs) =
                    Tracker::count(|| app.drive(query.as_mut()).expect("driver query"));
                assert_eq!(allocs, 0);
                let rows = rows
                    .map_err(|error| format!("{:?}", Reply::from(&error)))
                    .expect("query rows");
                let usage = rows.usage();
                let count = usage.values().get();
                assert_eq!(count, 2);
                assert_eq!(usage.bytes().get(), total);
                let (views, allocs) = Tracker::count(|| {
                    let mut values = Vec::new();
                    values.try_reserve_exact(count).expect("reserved views");
                    for row in rows.iter() {
                        let row = row.expect("decoded row");
                        values.push((row.low, row.middle, row.active, row.tags, row.high));
                    }
                    values
                });
                assert_eq!(allocs, 1);
                assert_eq!(views, [(3, 4, false, "[]", 5), (7, 8, true, "{}", 9)]);
                drop(views);
                let (result, count) = Tracker::count(|| rows.validate());
                result.expect("validated rows");
                assert_eq!(count, 0);
                for expected in [
                    Ok(Some((1, Some("value")))),
                    Ok(Some((0, None))),
                    Ok(None),
                    Err(()),
                ] {
                    let row = app
                        .drive(client.run_first::<ArrayQuery<true>, _, _, Option<Row<'_, '_, _, true>>>(()))
                        .expect("driver scalar")
                        .map_err(|error| format!("{:?}", Reply::from(&error)))
                        .expect("scalar query")
                        .expect("scalar row");
                    match expected {
                        Ok(expected) => {
                            let view = row.decode().expect("scalar decode");
                            assert_eq!(
                                view.map(|array| array.len()),
                                expected.map(|value| value.0),
                            );
                            let owned = row.into_owned().expect("owned scalar");
                            assert_eq!(
                                owned
                                    .as_ref()
                                    .map(|array| (array.len(), array.first().map(String::as_str),)),
                                expected,
                            );
                        }
                        Err(()) => {
                            for error in [row.decode().err(), row.into_owned().err()] {
                                assert!(matches!(
                                    error,
                                    Some(cartel_pg::Error::Protocol(Reason::RowTrailing { actual }))
                                        if actual.get() == 1
                                ));
                            }
                        }
                    }
                }
                let (row, allocs) =
                    Tracker::count(|| app.drive(client.run_first::<TextQuery, _, _, Row<'_, '_, _>>(())));
                let row = row
                    .expect("driver tiny row")
                    .unwrap_or_else(|error| panic!("{:?}", Reply::from(&error)));
                assert_eq!(allocs, 0);
                assert!(matches!(
                    row.validate(),
                    Err(cartel_pg::Error::Protocol(Reason::ColumnCount {
                        actual: 0,
                        expected: 2,
                    }))
                ));
            },|native| native.expect("native runtime").expect("PostgreSQL installation").expect("PostgreSQL session")).expect("PostgreSQL topology");
            server
                .finish()
                .expect("script execution")
                .expect("PostgreSQL script");
        },
    )
    .expect("script listener");
}

#[test]
fn owned_batch_failure() {
    let first = Database::text(3, b"first");
    let mut second = Database::text(7, b"second");
    second.push(9);
    TcpScript::with(
        |socket| Database::serve_batch(socket, [first.as_slice(), second.as_slice()]),
        |server| {
            let login = cartel_pg::Config::new("user".into(), "password".into(), "database".into())
                .expect("database credentials");
            let config = Database::config().expect("bounded PostgreSQL config");
            let plan = port::Port::<Database>::plan(login, config);
            topology::try_run(
                plan,
                server.addr(),
                (1, 1_000),
                Throughput,
                |app| {
                    let client = app.root_client();
                    app.drive(client.wait_ready())
                        .expect("driver ready")
                        .ok()
                        .expect("PostgreSQL ready");
                    let (rows, receive) = Tracker::measure(|| {
                        app.drive(client.run_all::<TextQuery, _, _>(()))
                            .expect("driver query")
                    });
                    let rows = rows.ok().expect("query rows");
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
                .expect("script execution")
                .expect("PostgreSQL script");
        },
    )
    .expect("script listener");
}

#[test]
fn rejects_invalid_utf8() {
    Database::with_row::<TextQuery, _, _>(
        &Database::text(3, &[0xff]),
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                assert!(matches!(
                    row.validate(),
                    Err(cartel_pg::Error::Protocol(Reason::TextUtf8 {
                        column: 1,
                        ..
                    }))
                ));
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
}

#[test]
fn rejects_scalar_width() {
    let mut bytes = Database::text(3, b"name");
    bytes[2..6].copy_from_slice(&7i32.to_be_bytes());
    Database::with_row::<TextQuery, _, _>(
        &bytes,
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                assert!(matches!(
                    row.validate(),
                    Err(cartel_pg::Error::Protocol(Reason::ColumnWidth {
                        column: 0,
                        ..
                    }))
                ));
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
}

#[test]
fn reports_missing_bytes() {
    Database::with_row::<TextQuery, _, _>(
        &[0, 2, 0, 0, 0, 7, 0, 0],
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                assert!(matches!(
                    row.decode(),
                    Err(cartel_pg::Error::Protocol(Reason::ColumnBytes {
                        column: 0, actual, required,
                    })) if actual.get() == 2 && required.get() == 7
                ));
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
}

#[test]
fn rejects_null_text() {
    let mut bytes = Database::text(3, b"");
    bytes[14..18].copy_from_slice(&(-1i32).to_be_bytes());
    Database::with_row::<TextQuery, _, _>(
        &bytes,
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                assert!(matches!(
                    row.validate(),
                    Err(cartel_pg::Error::Protocol(Reason::ColumnNull { column: 1 }))
                ));
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
}

#[test]
fn rejects_row_shape() {
    let mut bytes = Database::text(3, b"name");
    bytes[..2].copy_from_slice(&1u16.to_be_bytes());
    Database::with_row::<TextQuery, _, _>(
        &bytes,
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                assert!(matches!(
                    row.validate(),
                    Err(cartel_pg::Error::Protocol(Reason::ColumnCount {
                        actual: 1,
                        expected: 2
                    }))
                ));
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
    bytes[..2].copy_from_slice(&2u16.to_be_bytes());
    bytes.push(0);
    Database::with_row::<TextQuery, _, _>(
        &bytes,
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                assert!(matches!(
                    row.validate(),
                    Err(cartel_pg::Error::Protocol(Reason::RowTrailing { .. }))
                ));
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
}

#[test]
fn rejects_truncated_text() {
    let mut bytes = Database::text(3, b"name");
    bytes.pop();
    Database::with_row::<TextQuery, _, _>(
        &bytes,
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                assert!(matches!(
                    row.validate(),
                    Err(cartel_pg::Error::Protocol(Reason::ColumnBytes {
                        column: 1,
                        ..
                    }))
                ));
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
}

#[test]
fn retains_mixed_widths() {
    let mut bytes = Database::mixed(i64::MIN, i32::MIN, 1, "\x01[\"여름\"]".as_bytes(), i64::MAX);
    Database::with_row::<MixedRowAllRows, _, _>(
        &bytes,
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                let (view, count) = Tracker::count(|| row.decode());
                let view = view.expect("mixed scalar fields");
                assert_eq!(count, 0);
                assert_eq!(
                    (view.low, view.middle, view.active, view.tags, view.high),
                    (i64::MIN, i32::MIN, true, "[\"여름\"]", i64::MAX)
                );
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
    bytes[14..18].copy_from_slice(&3i32.to_be_bytes());
    Database::with_row::<MixedRowAllRows, _, _>(
        &bytes,
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                assert!(matches!(
                    row.validate(),
                    Err(cartel_pg::Error::Protocol(Reason::ColumnWidth {
                        column: 1,
                        ..
                    }))
                ));
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
}

#[test]
fn rejects_mixed_fields() {
    let bytes = Database::mixed(3, 4, 2, b"\x01[]", 5);
    Database::with_row::<MixedRowAllRows, _, _>(
        &bytes,
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                assert!(matches!(
                    row.validate(),
                    Err(cartel_pg::Error::Protocol(Reason::Bool {
                        column: 2,
                        actual: 2
                    }))
                ));
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
    let bytes = Database::mixed(3, 4, 1, b"\x02[]", 5);
    Database::with_row::<MixedRowAllRows, _, _>(
        &bytes,
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                assert!(matches!(
                    row.validate(),
                    Err(cartel_pg::Error::Protocol(Reason::JsonVersion {
                        column: 3,
                        actual: 2
                    }))
                ));
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
    let bytes = Database::mixed(3, 4, 1, b"\x01[\xff]", 5);
    Database::with_row::<MixedRowAllRows, _, _>(
        &bytes,
        |row| {
            assert!(
                row.is_ok(),
                "PostgreSQL row: {:?}",
                row.as_ref().err().map(Reply::from)
            );
            if let Ok(row) = row {
                assert!(matches!(
                    row.validate(),
                    Err(cartel_pg::Error::Protocol(Reason::JsonUtf8 { column: 3, valid, error }))
                        if valid.get() == 1 && error == cartel_pg::protocol::Utf8::One
                ));
            }
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
                .expect("PostgreSQL driver")
        },
    )
    .expect("PostgreSQL row fixture");
}

#[test]
fn owns_json_once() {
    let bytes = Database::mixed(3, 4, 1, b"\x01[]", 5);
    for allowed in 0..=1 {
        Database::with_row::<MixedRowAllRows, _, _>(
            &bytes,
            |row| {
                assert!(
                    row.is_ok(),
                    "PostgreSQL row: {:?}",
                    row.as_ref().err().map(Reply::from)
                );
                if let Ok(row) = row {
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
                }
            },
            |native| {
                native
                    .expect("native runtime")
                    .expect("PostgreSQL installation")
                    .expect("PostgreSQL session")
                    .expect("PostgreSQL driver")
            },
        )
        .expect("PostgreSQL row fixture");
    }
    let total = Database::with_row::<MixedRowAllRows, _, _>(&bytes[..bytes.len() - 1],|row| { assert!(row.is_ok(), "PostgreSQL row: {:?}", row.as_ref().err().map(Reply::from)); if let Ok(row) = row {
            let (result, bytes) = Tracker::usage(|| row.into_owned());
            assert!(matches!(
                result,
                Err(cartel_pg::Error::Protocol(Reason::ColumnBytes { column: 4, actual, required }))
                    if actual.get() == 7 && required.get() == 8
            ));
            assert_eq!(bytes, (1, 2));
        } },|native| native.expect("native runtime").expect("PostgreSQL installation").expect("PostgreSQL session").expect("PostgreSQL driver")).expect("PostgreSQL row fixture");
    assert_eq!(&total[..2], &total[2..]);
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
    let mut bytes = Wire::try_new(&[0, 0, 0, 4, 1, 2]).expect("bounded array");
    assert!(matches!(
        i32::__read(&mut bytes),
        Err(cartel_pg::Error::Protocol(Reason::ArrayBytes { .. }))
    ));
    assert_eq!(bytes.as_slice(), &[1, 2]);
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
fn array_collect_owns() {
    for (len, count, bytes) in [(0, 0, 0), (2, 3, 2 * size_of::<String>() + 11)] {
        let values: &[&[u8]] = &[b"first", b"second"];
        let input = ArrayQuery::wire(&values[..len], &[]);
        Database::with_row::<ArrayQuery, _, _>(
            &input,
            |row| {
                assert!(
                    row.is_ok(),
                    "PostgreSQL row: {:?}",
                    row.as_ref().err().map(Reply::from)
                );
                if let Ok(row) = row {
                    let array = row.decode().expect("array row");
                    let (owned, counts) =
                        Tracker::measure(|| Tracker::fail_after(count, || array.try_collect()));
                    let owned = owned.expect("owned array");
                    assert_eq!(owned, &["first", "second"][..len]);
                    assert_eq!(counts, [count, bytes, 0, 0]);
                    let ((), counts) = Tracker::measure(|| drop(owned));
                    assert_eq!(counts, [0, 0, count, bytes]);
                }
            },
            |native| {
                native
                    .expect("native runtime")
                    .expect("PostgreSQL installation")
                    .expect("PostgreSQL session")
                    .expect("PostgreSQL driver")
            },
        )
        .expect("PostgreSQL row fixture");
    }
}

#[test]
fn array_collect_fails() {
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
        Database::with_row::<ArrayQuery, _, _>(&bytes,|row| { assert!(row.is_ok(), "PostgreSQL row: {:?}", row.as_ref().err().map(Reply::from)); if let Ok(row) = row {
                let array = row.decode().expect("array row");
                if count == 3 {
                    for (allows, bytes) in [0, outer, outer + 5].into_iter().enumerate() {
                        let (result, counts) = Tracker::measure(|| {
                            Tracker::fail_after(allows, || array.try_collect())
                        });
                        assert!(matches!(
                            result,
                            Err(Allocation(o3::alloc::Error::Exhausted))
                        ));
                        assert_eq!(counts, [allows, bytes, allows, bytes]);
                    }
                }
                let (result, counts) =
                    Tracker::measure(|| Tracker::fail_after(count, || array.try_collect()));
                assert!(matches!(result, Err(Protocol(reason)) if match reason {
                    Reason::ArrayTrailing { actual } => !trailing.is_empty() && actual.get() == 1,
                    Reason::ArrayTextUtf8 { valid, error } => trailing.is_empty()
                        && valid.get() == 1 && error == cartel_pg::protocol::Utf8::One,
                    _ => false,
                }));
                assert_eq!(counts, [count, size, count, size]);
            } },|native| native.expect("native runtime").expect("PostgreSQL installation").expect("PostgreSQL session").expect("PostgreSQL driver")).expect("PostgreSQL row fixture");
    }
}
