use crate::common::external::{
    row::{AllTypes, AllTypesOrderedOptional},
    runtime::{self, Limits},
};

use cartel_pg::{Binary, Date, Range, Timestamp, Uuid, schema::TypedQuery};
use std::ops::Bound::{Excluded, Unbounded};

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn type_roundtrips_full() -> Result<(), runtime::Error> {
    Limits::default().try_database::<AllTypes>(|rt, client| {
        rt.drive((), dope_fiber::fiber!('_ => async move {
            client.command(
                "INSERT INTO cartel_pg_types VALUES
                 (1, 12345, 123456789, 9876543210, 1.5, 2.5, TRUE, 'rust √',
                  E'\\\\xcafebabe', '00112233-4455-6677-8899-aabbccddeeff',
                  '2001-09-09 01:46:39', '2024-10-04', 'a.b.c',
                  42, 43, TRUE, 'opt', E'\\\\xdead', '20202020-2020-2020-2020-202020202020',
                  '{1,2,3}', '{10,20,30}', '{x,y}', DEFAULT, DEFAULT),
                 (2, 0, 0, 0, 0.0, 0.0, FALSE, 'n',
                  E'\\\\x', '00000000-0000-0000-0000-000000000000',
                  '2001-09-09 01:46:39', '2024-10-04', 'z',
                  NULL, NULL, NULL, NULL, NULL, NULL, '{}', '{}', '{}', DEFAULT, DEFAULT)"
            ).await?;

            {
                let row = AllTypes::by_id(client, 1).await?;
                ::core::assert_eq!(row.0.0.id, 1);
                ::core::assert_eq!(row.0.0.v_i16, 12345);
                ::core::assert_eq!(row.0.0.v_i32, 123456789);
                ::core::assert_eq!(row.0.0.v_i64, 9876543210);
                ::core::assert!((row.0.0.v_f32 - 1.5).abs() < 1e-6);
                ::core::assert!((row.0.0.v_f64 - 2.5).abs() < 1e-9);
                ::core::assert!(row.0.0.v_bool);
                ::core::assert_eq!(row.0.0.v_string, "rust √");
                ::core::assert_eq!(row.0.1.v_bytes, ::std::vec![0xca, 0xfe, 0xba, 0xbe]);
                assert_eq!(row.0.1.v_uuid.to_string(), "00112233-4455-6677-8899-aabbccddeeff");
                ::core::assert_eq!(row.0.1.v_ltree.as_ref(), "a.b.c");
                ::core::assert_eq!(row.1.0.o_i32, Some(42));
                ::core::assert_eq!(row.1.0.o_i64, Some(43));
                ::core::assert_eq!(row.1.0.o_bool, Some(true));
                ::core::assert_eq!(row.1.0.label.as_deref(), Some("opt"));
                ::core::assert_eq!(row.1.0.o_bytes, Some(::std::vec![0xde, 0xad]));
                assert_eq!(row.1.0.o_uuid, Some(Uuid::from_bytes([0x20; 16])));

                let row2 = AllTypes::by_id(client, 2).await?;
                ::core::assert!(row2.1.0.o_i32.is_none());
                ::core::assert!(row2.1.0.o_i64.is_none());
                ::core::assert!(row2.1.0.o_bool.is_none());
                ::core::assert!(row2.1.0.label.is_none());
                ::core::assert!(row2.1.0.o_bytes.is_none());
                ::core::assert!(row2.1.0.o_uuid.is_none());
                assert_eq!(AllTypesOrderedOptional::STATEMENT_NAME, "AllTypes.ordered_optional");
                assert!(matches!(AllTypes::ordered_optional(client).await?.as_slice(),
                    [(second, -2), (first, -1)] if second == &row2.1.0 && first == &row.1.0));

                assert_eq!(row.1.1.arr_i32, [1, 2, 3]);
                assert_eq!(row.1.1.arr_i64, [10, 20, 30]);
                assert_eq!(row.1.1.arr_str, ["x", "y"]);
                let search = AllTypes::search(client, &[1, 4], &["x", "y"], "rust").await?;
                assert!(matches!(search.as_slice(), [(1, rank)] if *rank > 0.0));
                let missing = AllTypes::search(client, &[1, 4], &["x", "missing"], "rust").await?;
                assert!(missing.is_empty());
                assert_eq!(AllTypes::sizes(client, 2, &[1, 2], 1).await?, (None, 0, Some(2), 2));
                let matched = AllTypes::patterns(client, 1, "^op", "^OP").await?;
                assert_eq!(matched, (Some(true), Some(true), Some(true), Some(false)));
                let absent = AllTypes::patterns(client, 2, "^op", "^OP").await?;
                assert_eq!(absent, (None, None, None, None));
                let paths = AllTypes::paths(client, "a.b".into(), "a.b.c.d".into(), "RUST%").await?;
                assert_eq!(paths, [(1, String::from("$1::text $10"))]);
                let wide = Range::new((Excluded(4_294_967_296_i64), Unbounded));
                assert_eq!(AllTypes::ranges(client, 1, Range::new(-3..=4), wide).await?,
                           (Range::new(-3..5), Range::new(4_294_967_297..)));
                assert_eq!(AllTypes::ranges(client, 1, Range::Empty, Range::new(..)).await?,
                           (Range::Empty, Range::new(..)));
            }
            let arrays = AllTypes::arrays(client, &[1, 2, 3], &[10, 20, 30], &["x", "y"])
                .await?;
            assert_eq!(arrays.0, [1, 2, 3]);
            assert_eq!(arrays.1.0, [10, 20, 30]);
            assert_eq!(arrays.1.1, ["x", "y"]);
            let uuid = Uuid::from_bytes([0x31; 16]);
            let ts = Timestamp(100i64);
            let date = Date(1000i32);
            let ltree = cartel_pg::Ltree::from(&mut String::from("a.b.c"));
            let update = {
                let text = String::from("updated");
                AllTypes::set_values(client, 1, 321, 654, 987, false, 1.25, 6.5, &text,
                    vec![0xaa, 0xbb], Some(Binary(4_000_000_000u32.to_be_bytes())))
            };
            update.await?;
            AllTypes::set_optional(client, 1, None, Some(&[])).await?;
            AllTypes::set_temporal(client, 1, uuid, ts, date, ltree)
                .await?;
            let row = AllTypes::by_id(client, 1).await?;
            ::core::assert_eq!(row.0.0.v_i16, 321);
            ::core::assert_eq!(row.0.0.v_i32, 654);
            ::core::assert_eq!(row.0.0.v_i64, 987);
            ::core::assert!((row.0.0.v_f32 - 1.25).abs() < 1e-6);
            ::core::assert!((row.0.0.v_f64 - 6.5).abs() < 1e-9);
            ::core::assert!(!row.0.0.v_bool);
            ::core::assert_eq!(row.0.0.v_string, "updated");
            ::core::assert_eq!(row.0.1.v_bytes, ::std::vec![0xaa, 0xbb]);
            assert_eq!(row.1.0.o_i64, Some(4_000_000_000));
            assert_eq!((row.1.0.label, row.1.0.o_bytes), (None, Some(vec![])));
            assert_eq!(row.0.1.v_uuid, uuid);
            assert_eq!(row.0.1.v_ts, ts);
            assert_eq!(row.0.1.v_date, date);
            ::core::assert!(row.0.1.v_ltree == "a.b.c");
            Ok(())
        }))?
    })
}
