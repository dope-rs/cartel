use crate::protocol::parser::frame::raw;

/// A SCAN cursor and its borrowed key array sharing one retained reply.
pub struct Scan<'s, 'arena, 'region> {
    pub(crate) cursor: u64,
    pub(crate) keys: raw::Groups<'s, 'arena, 'region, 1>,
}

impl<'s, 'arena, 'region> Scan<'s, 'arena, 'region> {
    pub fn cursor(&self) -> u64 {
        self.cursor
    }

    pub fn keys(&self) -> &raw::Groups<'s, 'arena, 'region, 1> {
        &self.keys
    }
}
