use crate::common::types::UserId;
use cartel_pg::{
    protocol::{Reason, value::decode::RowReader},
    schema::{Row, desc},
};

pub struct Reject;

impl desc::Validate for Reject {
    const FORMAT: u16 = 0;

    fn validate(types: &mut desc::Types<'_>) -> Result<(), cartel_pg::Error> {
        <i64 as desc::Validate>::validate(types)
    }

    fn validate_values(reader: &mut RowReader<'_>) -> Result<(), cartel_pg::Error> {
        Self::decode(reader)?;
        Ok(())
    }
}

impl Row for Reject {
    type Description = Self;
    type View<'row> = Self;

    fn decode<'row>(_: &mut RowReader<'row>) -> Result<Self, cartel_pg::Error> {
        Err(cartel_pg::Error::Protocol(Reason::ColumnNull { column: 0 }))
    }

    fn decode_owned(reader: &mut RowReader<'_>) -> Result<Self, cartel_pg::Error> {
        Self::decode(reader)
    }
}

cartel_pg::pg_database! {
    pub enum Aggregate {}

    impl Aggregate {
        #[query(one)]
        pub fn count_all() -> i64 {
            (
                r#"SELECT COUNT(*) FROM "cartel_pg_users" AS q0_0 WHERE TRUE"#,
                (),
            )
        }

        #[query(scalar)]
        pub fn sum_doubled(min: i32, limit: i64, offset: i64) -> Option<Option<UserId>> {
            (
                r#"SELECT SUM((q0_0."age" * 2)) FROM "cartel_pg_users" AS q0_0 WHERE q0_0."age" >= $1 LIMIT $2 OFFSET $3"#,
                (min, limit, offset),
            )
        }

        #[query(scalar)]
        pub fn reject_id(min: i64) -> Option<Option<Reject>> {
            (
                r#"SELECT MIN(q0_0."id") FROM "cartel_pg_users" AS q0_0 WHERE q0_0."id" >= $1"#,
                (min,),
            )
        }
    }
}
