use crate::{
    protocol::parser::frame::{Bulk, Maybe, Scored},
    value::reply,
};

pub(in crate::protocol::parser::frame) trait Shape<const W: usize> {
    const NIL: bool = false;
    const SCORED: bool = false;
    const EXPECTED: reply::Expectation = reply::Expectation::Bulk;
}

impl<const W: usize> Shape<W> for Bulk<W> {}

impl Shape<1> for Maybe {
    const NIL: bool = true;
    const EXPECTED: reply::Expectation = reply::Expectation::BulkOrNil;
}

impl Shape<2> for Scored {
    const SCORED: bool = true;
}
