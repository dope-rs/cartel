use crate::{
    row::{self, column},
    value,
};

/// one or more columns that belong together
pub trait Part {
    type View<'l>;
    const COLUMNS: column::Column;
    fn read<'l>(fields: &mut impl row::Take<'l>) -> Result<Self::View<'l>, value::Cause>;
}

impl<T: value::Value> Part for T {
    type View<'l> = T::View<'l>;
    const COLUMNS: column::Column = column::Column::Value {
        leaf: T::CLASS,
        null: false,
    };
    fn read<'l>(fields: &mut impl row::Take<'l>) -> Result<Self::View<'l>, value::Cause> {
        T::read(fields.next()?)
    }
}

impl<P: Part> Part for Option<P> {
    type View<'l> = Option<P::View<'l>>;
    const COLUMNS: column::Column = P::COLUMNS.optional();
    fn read<'l>(fields: &mut impl row::Take<'l>) -> Result<Self::View<'l>, value::Cause> {
        fields.optional::<P>()
    }
}
