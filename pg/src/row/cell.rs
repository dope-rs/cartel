use crate::{row, value};

pub trait Cell: row::Part {
    const LEAF: row::Leaf;
    const NULL: bool;
    fn item<'l>(fields: &mut row::Fields<'l>) -> Result<Self::View<'l>, value::Cause>;
}

impl<T: value::Value> Cell for T {
    const LEAF: row::Leaf = row::Leaf {
        types: T::TYPES,
        arrays: T::ARRAYS,
        text: T::TEXT,
        holes: T::HOLES,
        sure: T::SURE.is_some(),
    };
    const NULL: bool = false;
    fn item<'l>(fields: &mut row::Fields<'l>) -> Result<T::View<'l>, value::Cause> {
        T::item(fields.next()?.ok_or(value::Cause::Null)?)
    }
}

impl<T: value::Value> Cell for Option<T> {
    const LEAF: row::Leaf = T::LEAF;
    const NULL: bool = true;
    fn item<'l>(fields: &mut row::Fields<'l>) -> Result<Option<T::View<'l>>, value::Cause> {
        fields.next()?.map(T::item).transpose()
    }
}
