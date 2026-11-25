use super::Cursor;
use crate::schema::Row;

pub trait Sealed: Row {
    fn read<'row>(cursor: &mut Cursor<'row>) -> Self::View<'row>;
}
