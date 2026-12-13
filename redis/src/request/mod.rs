//! Borrowed request payloads written directly into the Redis wire frame.

pub mod batch;
pub mod encode;
#[doc(hidden)]
pub mod sequence;

use std::{iter, num};

use dope::net::link::egress::load;
use o3::buffer::{
    segments::Chunks,
    write::{consume, measured::Overflow},
};

/// Exact request representation or pool limit that rejected one frame.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Error {
    Length { actual: usize, maximum: usize },
    Add { left: usize, right: usize },
    Mul { left: usize, right: usize },
    Capacity(consume::Error),
    Write(consume::Error),
    Entries { required: num::NonZero<usize> },
    BulkLength { declared: usize, actual: usize },
    Items { declared: usize, actual: usize },
    Incomplete { remaining: num::NonZero<usize> },
    Egress(load::Error),
}

impl From<Overflow> for Error {
    fn from(Overflow { left, right }: Overflow) -> Self {
        Self::Add { left, right }
    }
}

impl Error {
    pub(crate) const NO_FRAME: Self = Self::Entries {
        required: num::NonZero::<usize>::MIN,
    };
}

/// A RESP bulk-string payload with an exact logical length.
///
/// `chunks` must yield exactly `len` bytes in wire order.
pub trait Bulk {
    /// Returns the payload length without traversing its chunks.
    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the complete bytes when this value has a contiguous representation.
    fn contiguous(&self) -> Option<&[u8]> {
        None
    }

    /// Iterates the payload without joining its borrowed chunks.
    fn chunks(&self) -> Chunks<'_, impl Iterator<Item = &[u8]>>;
}

impl<T> Bulk for T
where
    T: AsRef<[u8]> + ?Sized,
{
    fn len(&self) -> usize {
        self.as_ref().len()
    }

    fn contiguous(&self) -> Option<&[u8]> {
        Some(self.as_ref())
    }

    fn chunks(&self) -> Chunks<'_, impl Iterator<Item = &[u8]>> {
        Chunks::<iter::Empty<_>>::One(Some(self.as_ref()))
    }
}

const _: () = assert!(std::mem::size_of::<Error>() == 3 * std::mem::size_of::<usize>());
