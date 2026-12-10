pub mod bulks;
pub mod coords;
pub mod pair;
use crate::protocol::parser::frame::Groups;

use o3::{alloc, mem::rc};

/// A SCAN cursor and its borrowed key array sharing one retained reply.
pub struct Scan<'s, 'a, 'd, const WIDTH: usize = 1, const N: usize = 0>(
    pub(crate) (u64, Groups<'s, 'a, 'd, 1>, [usize; N]),
);

impl<'s, 'a, 'd, const W: usize, const N: usize> Scan<'s, 'a, 'd, W, N> {
    pub fn cursor(&self) -> u64 {
        self.0.0
    }

    pub fn keys(&self) -> &Groups<'s, 'a, 'd, 1> {
        &self.0.1
    }

    pub fn column_bytes(&self) -> [usize; N] {
        self.0.2
    }
}

#[derive(Debug)]
pub enum Error {
    Allocation(alloc::Error),
    Retain(rc::Error),
}

impl<'d, const ID: u8> From<Error> for crate::ReplyFailure<'_, 'd, ID> {
    fn from(error: Error) -> Self {
        Self::Control(match error {
            Error::Allocation(e) => crate::Error::Allocation(e),
            Error::Retain(e) => crate::Error::ResponseRetain(e),
        })
    }
}
