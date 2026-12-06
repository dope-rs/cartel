use crate::common::external::{
    Db, runtime,
    user::{Aggregate, AggregateRejectId, Lookup, Write},
};
use cartel_pg::api::results::owned;
use cartel_pg::{protocol::Reason, schema::TypedQuery as _};

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn scalar_results() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        rt.drive(dope_fiber::fiber!('_ => async move {
            let params = [(0, 1, 0), (51, 1, 0), (0, 0, 0)];
            let values = Aggregate::sum_doubled_each(&client, &params).await;
            for (value, expected) in values.zip([Some(Some(292)), Some(None), None]) {
                let value = value?;
                assert_eq!(
                    value.as_ref().map(|row| row.decode()).transpose()
                        .map_err(runtime::Operation::Decode)?.map(|value| value.map(|value| value.id)),
                    expected
                );
                let value = value.map(|row| row.into_owned()).transpose()
                    .map_err(runtime::Operation::Decode)?;
                assert_eq!(value.map(|row| row.map(|value| value.id)), expected);
            }
            assert_eq!(AggregateRejectId::RESULT_FORMAT_CODES, &[0]);
            for (min, null) in [(0, false), (6, true)] {
                let row = Aggregate::reject_id(client, min)
                    .await?
                    .expect("aggregate row");
                for result in [row.decode(), row.into_owned()] {
                    assert!(match result {
                        Ok(None) => null,
                        Err(cartel_pg::Error::Protocol(Reason::ColumnNull {
                            column: 0,
                        })) => !null,
                        _ => false,
                    });
                }
            }
            assert_eq!(Aggregate::count_all_each(&client, &[]).await.len(), 0);
            let params = [(true, 7), (false, 0), (true, 0)];
            let mut values = Aggregate::optional_id_each(&client, &params).await;
            assert_eq!(values.len(), 3);
            assert!(matches!(values.next_back(), Some(Err(owned::Error::Decode(
                cartel_pg::Error::Protocol(Reason::ColumnNull { column: 0 })
            )))));
            assert_eq!(values.next().expect("id")?, Some(7));
            assert_eq!(values.last().expect("absent")?, None);
            assert!(matches!(Lookup::id_plus_one(client, -1).await,
                Err(owned::Error::Query(error)) if matches!(error.as_driver(), Some(cartel_pg::Error::NotFound))));
            let writes = [(81, "first"), (1, "duplicate"), (82, "last")]
                .map(|(id, name)| (id, name.to_owned(), 30, 1.0, true));
            let mut outcomes = Write::add_each(&client, &writes).await;
            outcomes.next().expect("first insert")?;
            let failed = outcomes.next().expect("second insert");
            assert_eq!(failed.as_ref().err().and_then(|error| error.as_server())
                .map(|error| error.fields().code().as_str()), Some("23505"));
            outcomes.next().expect("third insert")?;
            for (row, id) in Lookup::by_id_each(&client, &[82, 81]).await.zip([82, 81]) {
                assert_eq!(row?.decode().map_err(runtime::Operation::Decode)?.id, id);
            }
            Ok(())
        }))?
    })
}
