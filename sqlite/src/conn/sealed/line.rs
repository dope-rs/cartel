use crate::{
    conn::sealed::{field, program},
    row::{self, Part as _},
    value,
};
use std::cell;

pub struct Line<'l> {
    row: program::Live<'l>,
    room: &'l cell::Cell<u32>,
    column: i32,
}

impl<'l> Line<'l> {
    pub(super) const fn new(row: program::Live<'l>, room: &'l cell::Cell<u32>) -> Self {
        Self {
            row,
            room,
            column: 0,
        }
    }

    pub(crate) fn pop(&mut self) -> field::Field<'l> {
        // SAFETY: a `Stand` lent its row, the opening judged that it has what a type reads, and each goes once
        let value = unsafe {
            use crate::conn::sealed::calls::sqlite3_column_value;
            sqlite3_column_value(self.row, self.column)
        };
        self.column += 1;
        field::Field::new(self.row, self.room, value)
    }

    pub(crate) fn view<T: row::Read>(mut self) -> Result<T::View<'l>, value::Cause> {
        Ok(T::view(T::Parts::read(&mut self)?))
    }
}
