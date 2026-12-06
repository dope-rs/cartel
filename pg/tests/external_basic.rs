use crate::common::external::runtime::Limits;
use crate::common::external::{Db, runtime};
use cartel_pg::api::{results::owned::Convert as _, traits::Stream as _};
use std::{thread, time::Duration};

use cartel_pg::reply;
use o3::base::time::Positive;

use crate::common::external::user::{Lookup, Write};

pub mod common;

#[test]
#[ignore = "requires PostgreSQL"]
fn rebinds_json() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        let original = cartel_pg::Jsonb::from(&mut String::from("[]"));
        let row = rt.drive(Lookup::document(client, original.as_param()))??;
        let retained = row.try_retain().map_err(runtime::Operation::Decode)?;
        assert_eq!(retained.as_param().as_ptr(), retained.as_ptr());
        let echoed = rt.drive(Lookup::document(client, retained.as_param()))??;
        let portable = echoed
            .try_retain()
            .map_err(runtime::Operation::Decode)?
            .try_owned()
            .map_err(|(_, error)| runtime::Operation::Decode(error.into()))?;
        let params = [
            original.as_param(),
            retained.as_param(),
            portable.as_param(),
        ];
        for row in rt.drive(Lookup::document_each(client, &params))? {
            assert_eq!(row?.decode().map_err(runtime::Operation::Decode)?, "[]");
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires PostgreSQL"]
fn array_dimensions() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        let row = rt.drive(Lookup::dimensions(client))?.try_own()?;
        assert_eq!(row, (4, Some(12), None));
        Ok(())
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn dispatch_kinds() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
            let mut source = String::from(r#"{"labels":{"default":"active"}}"#);
            let document = cartel_pg::Jsonb::from(&mut source);
            let values = Lookup::builtin_values(
                client, "^(al)(z)?", &document, &["default"], cartel_pg::TimestampTz(i64::MIN),
            ).await.try_own()?;
            let [(alice, captures, label_score, (now, hour, bounds)), (bob, miss, (label, _), (next, _, _))] =
                values.as_slice() else { unreachable!("rows") };
            ::core::assert_eq!(alice, "AL");
            ::core::assert_eq!(bob, "BOB");
            ::core::assert_eq!(*captures, Some(vec![Some("al".to_owned()), None]));
            ::core::assert!(miss.is_none());
            ::core::assert_eq!(*label_score, (Some("active".to_owned()), 30.0));
            ::core::assert!(label.is_none());
            ::core::assert_eq!(now.0, next.0);
            ::core::assert!(hour.is_none());
            ::core::assert_eq!((bounds.0, bounds.1, bounds.2.to_bits()), (i16::MIN, i64::MIN, (-0.0f32).to_bits()));

            let u = Lookup::by_id(client, 1)
                .await
                .try_own()?;
            ::core::assert_eq!(u.id, 1);
            ::core::assert_eq!(u.name, "alice");
            ::core::assert_eq!(u.age, 30);
            ::core::assert!((u.score - 9.5).abs() < 1e-9);
            ::core::assert!(u.active);
            ::core::assert_eq!(u.nickname.as_deref(), Some("al"));
            ::core::assert!(u.avatar.is_none());

            ::core::assert!(::core::matches!(
                Lookup::by_id(client, 999).await,
                Err(reply::Error::Driver(cartel_pg::Error::NotFound))
            ));

            ::core::assert!(
                Lookup::maybe_by_id(client, 999)
                    .await
                    .try_own()?
                    .is_none()
            );
            ::core::assert!(
                Lookup::maybe_by_id(client, 2)
                    .await
                    .try_own()?
                    .is_some()
            );

            let all = Lookup::all_rows(client)
                .await
                .try_own()?;
            ::core::assert_eq!(all.len(), 5);

            let names = Lookup::names_min_id(client, 3)
                .await
                .try_own()?;
            ::core::assert_eq!(names, ::std::vec!["carol", "dave", "한국어 √"]);

            let pairs = Lookup::id_names(client)
                .await
                .try_own()?;
            ::core::assert_eq!(pairs.len(), 5);
            ::core::assert_eq!(pairs[0], (1, "alice".to_string()));

            ::core::assert_eq!(Lookup::first_per_state(client).await.try_own()?, [3, 1]);
            let neighbors = Lookup::neighbors(client).await.try_own()?;
            ::core::assert_eq!(neighbors.first(), Some(&(1, None, Some(2))));
            ::core::assert_eq!(neighbors.last(), Some(&(5, Some(4), None)));
            ::core::assert_eq!(Lookup::preceding(client).await.try_own()?, [(1, None), (2, Some(1)), (3, Some(2)), (4, Some(3)), (5, Some(4))]);
            ::core::assert_eq!(Lookup::readers(client).await.try_own()?, [2, 1]);
            ::core::assert_eq!(Lookup::missing_successor(client).await.try_own()?, [(5, None)]);
            Write::bulk(client, &[7, 8, 9], &["alpha", "BETA", "Gamma"]).await?;
            ::core::assert_eq!(Write::picked(client, &[9, 7], "A%").await.try_own()?, [7]);
            Write::relabel(client, &[7, 9], &["zed", "ALPHA"]).await?;
            ::core::assert_eq!(Write::picked(client, &[9, 7], "A%").await.try_own()?, [9]);
            ::core::assert_eq!(Lookup::id_plus_one(client, 3).await?, 4);
            Ok::<(), runtime::Operation>(())
        }))??;
        let mut stream = Lookup::all_stream(client);
        let mut streamed = Vec::new();
        while let Some(user) = rt.drive(stream.next())?? {
            streamed.push(user.into_owned().map_err(runtime::Operation::Decode)?);
        }
        ::core::assert_eq!(streamed.len(), 5);
        ::core::assert_eq!(streamed[0].id, 1);
        Ok(())
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn row_stream_deadline() -> Result<(), runtime::Error> {
    Db::try_run(
        Limits {
            window: Some(Positive::from_millis::<100>()),
            ..Limits::default()
        },
        |rt, client| {
            let mut stream = Lookup::all_stream(client);
            let first = rt.drive(stream.next())??;
            ::core::assert!(first.is_some(), "first row must arrive");
            thread::sleep(Duration::from_millis(150));
            ::core::assert!(
                ::core::matches!(
                    rt.drive(stream.next())?,
                    Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout)))
                        if timeout.phase() == cartel_pg::RequestPhase::Response
                ),
                "stream deadline must not rearm per row"
            );
            Ok(())
        },
    )
}
