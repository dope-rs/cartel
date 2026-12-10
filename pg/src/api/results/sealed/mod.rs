use crate::{api::results::Row, schema};
use std::ptr;

pub(super) mod rows;

pub(super) fn lend<'r, 'p, 'd, T: schema::Row>(
    slot: &'r mut Option<Row<'p, 'd, T>>,
    row: Row<'p, 'd, T>,
) -> Result<T::View<'r>, crate::Error> {
    let row = ptr::from_ref(slot.insert(row));
    // SAFETY: the exclusive slot keeps the row and its credit through a successful loan.
    // Only a failed decode releases it, when there is no outstanding view.
    match unsafe { &*row }.decode() {
        Ok(view) => Ok(view),
        Err(error) => {
            *slot = None;
            Err(error)
        }
    }
}
