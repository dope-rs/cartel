use crate::common::external::Db;
use crate::common::port::Reply;
use cartel_pg::{protocol::Reason, schema::TypedQuery as _};
use std::env::var_os;

use crate::common::{
    env,
    external::{
        own,
        reports::{Aggregate, AggregateRejectId},
    },
};

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn scalar_results() {
    Db::try_run(
        env::NAMES.map(var_os),
        Default::default(),
        |rt, client| {
            let result = rt.drive(dope_fiber::fiber!('_ => async move {
                for (min, limit, offset, expected) in [
                    (0, 1, 0, Some(Some(292))),
                    (51, 1, 0, Some(None)),
                    (0, 0, 0, None),
                ] {
                    let value = Aggregate::sum_doubled(client, min, limit, offset)
                        .await
                        .map_err(own::Error::Query)?;
                    assert_eq!(
                        value.as_ref().map(|row| row.decode()).transpose()
                            .map_err(own::Error::Decode)?.map(|value| value.map(|value| value.id)),
                        expected
                    );
                    let value = value.map(|row| row.into_owned()).transpose()
                        .map_err(own::Error::Decode)?;
                    assert_eq!(value.map(|row| row.map(|value| value.id)), expected);
                }
                assert_eq!(AggregateRejectId::RESULT_FORMAT_CODES, &[0]);
                for (min, null) in [(0, false), (6, true)] {
                    let row = Aggregate::reject_id(client, min)
                        .await
                        .map_err(own::Error::Query)?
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
                Ok::<(), own::Error<'_>>(())
            }))?;
            assert!(result.is_ok(), "scalar result modes must remain distinct");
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
