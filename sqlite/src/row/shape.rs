use crate::row::{self, Part as _, column};

pub trait Shape {
    const COLUMNS: column::Column;
    const MODEL: Option<&'static row::Model>;
}

impl Shape for () {
    const COLUMNS: column::Column = column::Column::NONE;
    const MODEL: Option<&'static row::Model> = None;
}

impl<T: row::Read> Shape for T {
    const COLUMNS: column::Column = T::Parts::COLUMNS;
    const MODEL: Option<&'static row::Model> = T::MODEL;
}
