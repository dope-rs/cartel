use crate::common::external::Db;
use crate::common::external::runtime::Limits;
use crate::common::port::Reply;
use cartel_pg::api::traits::Stream as _;
use common::env;
use std::env::var_os;
use std::{thread, time::Duration};

use cartel_pg::reply;
use o3::base::time::Positive;

use crate::common::external::{own, own::Convert as _, user::Lookup};

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn dispatch_kinds() {
    Db::try_run(
        env::NAMES.map(var_os),
        Default::default(),
        |rt, client| {
            let result = rt.drive(dope_fiber::fiber!('_ => async move {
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

                ::core::assert_eq!(
                    Lookup::id_plus_one(client, 3)
                        .await
                        .try_own()?,
                    4
                );
                Ok::<(), own::Error<'_>>(())
            }))?;
            assert!(result.is_ok(), "query dispatch must preserve rows");
            let mut stream = Lookup::all_stream(client);
            let mut streamed = Vec::new();
            let result = (|| -> Result<(), own::Error<'_>> {
                while let Some(user) = rt
                    .drive(stream.next())
                    .expect("runtime drive")
                    .map_err(own::Error::Query)?
                {
                    streamed.push(user.into_owned().map_err(own::Error::Decode)?);
                }
                Ok(())
            })();
            assert!(result.is_ok(), "seeded user stream rows must decode");
            ::core::assert_eq!(streamed.len(), 5);
            ::core::assert_eq!(streamed[0].id, 1);
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn row_stream_deadline() {
    Db::try_run(
        env::NAMES.map(var_os),
        Limits {
            window: Some(Positive::from_millis::<100>()),
            ..Limits::default()
        },
        |rt, client| {
            let mut stream = Lookup::all_stream(client);
            let first = rt.drive(stream.next())?;
            ::core::assert!(matches!(first, Ok(Some(_))), "first row must arrive");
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
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}
