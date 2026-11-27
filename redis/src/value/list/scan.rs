use crate::value::list::bulks;

/// A SCAN cursor and its borrowed key array sharing one retained reply.
pub struct Scan<'s, 'arena, 'region> {
    pub(crate) cursor: u64,
    pub(crate) keys: bulks::Groups<'s, 'arena, 'region, 1>,
}

impl<'s, 'arena, 'region> Scan<'s, 'arena, 'region> {
    pub fn cursor(&self) -> u64 {
        self.cursor
    }

    pub fn keys(&self) -> &bulks::Groups<'s, 'arena, 'region, 1> {
        &self.keys
    }
}
