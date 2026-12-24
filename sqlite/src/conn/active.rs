use std::cell;

/// the statement that runs: its place, what its rows may still take, what is to be done behind it
#[derive(Default)]
pub(crate) struct Active {
    pub(super) place: u16,
    pub(super) is_held: bool,
    pub(super) is_counted: bool,
    pub(super) rows: u32,
    pub(crate) room: cell::Cell<u32>,
    pub(super) total: i64,
}

impl Active {
    pub(super) const LAST: u32 = u32::MAX;

    /// one row more, unless the limit is reached
    pub(crate) fn count(&mut self) -> Option<u32> {
        let rows = self.rows.checked_sub(1)?;
        self.rows = rows;
        Some(rows)
    }
}
