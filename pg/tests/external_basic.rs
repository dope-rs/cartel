use crate::common::external::runtime::{self, Limits};
use cartel_pg::api::ExtractFirst;
use cartel_pg::api::results::Row;
use cartel_pg::{api::traits::Stream as _, reply, schema::TypedQuery as _};
use dope_fiber::session::Drive as _;

use crate::common::external::user::{Basic, Copy, Lookup, LookupById};

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn dispatch_kinds() -> Result<(), runtime::Error> {
    Limits::default().try_database::<Basic>(|rt, client| {
        rt.drive((), dope_fiber::fiber!('_ => async move {
            {
                let original = cartel_pg::Jsonb::from(String::from("[]"));
                let document = original.as_param();
                let row = Basic::document(client, document).await?;
                let retained = row.try_retain().map_err(runtime::Operation::Decode)?;
                let view = retained.as_param();
                assert_eq!(view.as_ptr(), retained.as_ptr());
                let echoed = Basic::document(client, view).await?;
                let portable = echoed
                    .try_retain()
                    .map_err(runtime::Operation::Decode)?
                    .try_owned()
                    .map_err(|(_, error)| runtime::Operation::Decode(error.into()))?;
                let params = [document, view, portable.as_param()];
                for row in Basic::document_each(client, &params).await {
                    assert_eq!(row?.decode().map_err(runtime::Operation::Decode)?, "[]");
                }
            }
            {
                let document = cartel_pg::Jsonb::from(String::from(r#"{"labels":{"default":"active"}}"#));
                let tx = client.begin().await?;
                let values = Basic::builtin_values(
                    &tx, "^(al)(z)?", &document, &["default"], cartel_pg::TimestampTz(i64::MIN),
                ).await?;
                let [((1, alice), Some(captures), (Some(label), score), (now, None, bounds)),
                     ((2, bob), None, (None, _), (next, _, _))] =
                    values.as_slice() else { unreachable!("rows") };
                ::core::assert_eq!(alice, "AL");
                ::core::assert_eq!(bob, "BOB");
                assert!(matches!(captures.as_slice(), [Some(capture), None] if capture == "al"));
                assert_eq!((label.as_str(), *score), ("active", 30.0));
                ::core::assert_eq!(now.0, next.0);
                ::core::assert_eq!((bounds.0, bounds.1, bounds.2.to_bits()), (i16::MIN, i64::MIN, (-0.0f32).to_bits()));
                assert_eq!(Basic::readers(&tx).await?, [2, 1]);
                tx.commit().await?;
            }
            {
                let users = Basic::set_rows(client).await?;
                assert!(users.iter().map(|user| user.id).eq(1..=5));
                let u = &users[0];
                assert_eq!((u.id, u.name.as_str(), u.age, u.active), (1, "alice", 30, true));
                ::core::assert!((u.score - 9.5).abs() < 1e-9);
                assert_eq!((u.nickname.as_deref(), u.avatar.as_deref()), (Some("al"), None));
            }

            ::core::assert!(::core::matches!(
                Lookup::by_id(client, 999).await,
                Err(reply::Error::Driver(cartel_pg::Error::NotFound))
            ));

            ::core::assert!(LookupById::run::<_, _, _, _, _, ExtractFirst<Option<Row<'_, '_, _>>>, (), _>(client, 999).await?.is_none());
            ::core::assert!(LookupById::run::<_, _, _, _, _, ExtractFirst<Option<Row<'_, '_, _>>>, (), _>(client, 2).await?.is_some());

            let mut names = Basic::state_names_each(client, &[3, 6]).await;
            assert!(names.next().expect("matching users")?.iter()
                .map(|(name, first)| (name.as_str(), *first))
                .eq([("carol", 3), ("dave", 1), ("한국어 √", 1)]));
            ::core::assert!(names.next_back().expect("empty result")?.is_empty());

            assert_eq!(Basic::missing_successor(client).await?, [(5, None, (4, Some(12), None))]);
            Copy::bulk(client, &[7, 8, 9], &["alpha", "BETA", "Gamma"]).await?;
            Copy::bulk(client, &[7], &["alpha"]).await?;
            ::core::assert_eq!(Copy::picked(client, &[9, 7], "A%").await?, [7]);
            Copy::relabel(client, &[7, 9], &["zed", "ALPHA"]).await?;
            ::core::assert_eq!(Copy::picked(client, &[9, 7], "A%").await?, [9]);
            ::core::assert_eq!(Basic::copy_label(client, 7, 9).await?, "ALPHA");
            {
                let row = Basic::delete_matching(client, 7).await?.expect("matching item");
                let item = row.decode().map_err(runtime::Operation::Decode)?;
                assert_eq!((item.id, item.label), (7, "ALPHA"));
            }
            ::core::assert_eq!(Copy::picked(client, &[9, 7], "%").await?, [9]);
            ::core::assert_eq!(Lookup::id_plus_one(client, 3).await?, 4);
            let rows = Basic::neighbors(client).await?;
            let mut stream = Lookup::all_stream(client);
            let expected = [
                (1, "alice", 1, None, Some(2), None),
                (2, "bob", 2, Some(1), Some(3), None),
                (3, "carol", 1, Some(2), Some(4), Some(b"\xca\xfe".as_slice())),
                (4, "dave", 3, Some(3), Some(5), Some(b"\xde\xad\xbe\xef".as_slice())),
                (5, "한국어 √", 4, Some(4), None, None),
            ];
            assert_eq!(rows.len(), expected.len());
            for (row, (id, name, rank, prev, next, avatar)) in rows.into_iter().zip(expected) {
                let ((key, label), counts_and_ranks, neighbors) = row;
                assert_eq!((key, label.as_str(), counts_and_ranks, neighbors),
                           (id, name, (id, id, id, rank), (prev, prev, next)));
                let user = stream.next().await?.expect("seeded user");
                assert_eq!((user.id, user.name.as_str(), user.avatar.as_deref()), (id, name, avatar));
            }
            assert!(stream.next().await?.is_none());
            Ok(())
        }))?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn row_stream_deadline() -> Result<(), runtime::Error> {
    use crate::common::external::Db;
    use o3::base::time::Positive;
    use std::{thread, time::Duration};

    Limits {
        window: Some(Positive::from_millis::<100>()),
        ..Limits::default()
    }
    .try_database::<Db>(|rt, client| {
        let mut stream = Lookup::all_stream(client);
        let first = rt.drive((), stream.next())??;
        ::core::assert!(first.is_some(), "first row must arrive");
        thread::sleep(Duration::from_millis(150));
        ::core::assert!(
            ::core::matches!(
                rt.drive((), stream.next())?,
                Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout)))
                    if timeout.phase() == cartel_pg::RequestPhase::Response
            ),
            "stream deadline must not rearm per row"
        );
        Ok(())
    })
}
