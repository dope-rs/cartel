use crate::{
    row::{self, leaf},
    value,
};
use o3::data::bytes::{json, write};

pub enum Unread {}

impl row::Part<write::Jury> for Unread {
    type View<'l> = write::Unread<'l>;
    const COLUMNS: leaf::Column = <String as row::Part>::COLUMNS;
    const LEAST: usize = <String as row::Part>::LEAST;
    #[inline(always)]
    fn read<'r, 'l: 'r, const SURE: bool>(
        fields: row::Fields<'l>,
        jury: &'r write::Jury,
        after: usize,
    ) -> Result<(Self::View<'r>, row::Fields<'l>), (usize, value::Cause)> {
        match fields.sized(after) {
            Some((field, rest)) => Ok((field.unread(jury), rest)),
            None => Err((0, value::Cause::Short)),
        }
    }
}

impl row::Part<write::Jury> for json::Raw<Unread> {
    type View<'l> = json::Raw<write::Unread<'l>>;
    const COLUMNS: leaf::Column = <json::Raw<String> as row::Part>::COLUMNS;
    const LEAST: usize = <json::Raw<String> as row::Part>::LEAST;
    #[inline(always)]
    fn read<'r, 'l: 'r, const SURE: bool>(
        fields: row::Fields<'l>,
        jury: &'r write::Jury,
        after: usize,
    ) -> Result<(Self::View<'r>, row::Fields<'l>), (usize, value::Cause)> {
        use crate::value::Served;
        let (text, rest) = Unread::read::<SURE>(fields, jury, after)?;
        Ok((Served(text).into(), rest))
    }
}
