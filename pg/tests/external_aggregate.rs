use crate::common::external::{
    Db,
    runtime::{self, Limits},
    user::{Aggregate, AggregateRejectId, Lookup, Write},
};
use cartel_pg::{protocol::Reason, reply, schema::TypedQuery as _};
use dope_fiber::session::Drive as _;

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn scalar_results() -> Result<(), runtime::Error> {
    Limits::default().try_database::<Db>(|rt, client| {
        rt.drive((), dope_fiber::fiber!('_ => async move {
            let params = [(0, 1, 0), (51, 1, 0), (0, 0, 0)];
            let values = Aggregate::sum_doubled_each(&client, &params).await;
            for (value, expected) in values.zip([Some(Some(292)), Some(None), None]) {
                let actual = value?.map(|row| {
                    let id = row.decode()?.map(|user| user.id);
                    assert_eq!(row.into_owned()?.map(|user| user.id), id);
                    Ok(id)
                }).transpose().map_err(runtime::Operation::Decode)?;
                assert_eq!(actual, expected);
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
            let null = values.next_back().expect("NULL reply");
            assert!(matches!(&null, Err(error) if matches!(error.kind(), reply::Kind::Decode(_))));
            assert!(matches!(null.map_err(|error| error.try_own()), Err(Ok(reply::owned::Error::Decode(
                cartel_pg::Error::Protocol(Reason::ColumnNull { column: 0 })
            )))));
            assert_eq!(values.next().expect("id")?, Some(7));
            assert_eq!(values.last().expect("absent")?, None);
            assert!(matches!(Lookup::id_plus_one(client, -1).await,
                Err(reply::Error::Driver(cartel_pg::Error::NotFound))));
            let writes = [(81, "first"), (1, "duplicate"), (82, "last")]
                .map(|(id, name)| (id, name.to_owned(), 30, 1.0, true));
            let mut outcomes = Write::add_each(&client, &writes).await;
            outcomes.next().expect("first insert")?;
            let Err(reply::Error::Server(error)) = outcomes.next().expect("second insert")
                else { unreachable!("server") };
            assert_eq!(error.primary().code.as_str(), "23505");
            outcomes.next().expect("third insert")?;
            for (row, id) in Lookup::by_id_each(&client, &[82, 81]).await.zip([82, 81]) {
                assert_eq!(row?.decode().map_err(runtime::Operation::Decode)?.id, id);
            }
            Ok(())
        }))?
    })
}
