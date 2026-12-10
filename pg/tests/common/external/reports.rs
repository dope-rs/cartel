use cartel_pg::{
    protocol::{Reason, value::decode::RowReader},
    schema::{Row, desc},
};

pub struct Reject;

impl Reject {
    const ERROR: cartel_pg::Error = cartel_pg::Error::Protocol(Reason::ColumnNull { column: 0 });
}

impl desc::Validate for Reject {
    const FORMAT: u16 = 0;

    fn validate(types: &mut desc::Types<'_>) -> Result<(), cartel_pg::Error> {
        <i64 as desc::Validate>::validate(types)
    }

    fn values(_: &mut RowReader<'_>) -> Result<(), cartel_pg::Error> {
        Err(Self::ERROR)
    }
}

impl Row for Reject {
    type Description = Self;
    type Decoder = ();
    type View<'row> = Self;

    fn decode<'row>(_: &mut RowReader<'row>) -> Result<Self, cartel_pg::Error> {
        Err(Self::ERROR)
    }

    fn decode_owned(_: &mut RowReader<'_>) -> Result<Self, cartel_pg::Error> {
        Err(Self::ERROR)
    }
}
