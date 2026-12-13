use crate::{Error, row};
use o3::alloc::array;

pub struct Retainer<'arena, T: Copy>(array::raw::Records<'arena, T>);

impl<'arena, T: Copy> Retainer<'arena, T> {
    pub(crate) fn new(storage: row::Arena<'arena>, items: usize) -> Result<Self, Error> {
        storage
            .storage
            .try_records(items)
            .map(Self)
            .map_err(|left| Error::RowLayout {
                required: align_of::<T>(),
                available: left,
            })
    }

    pub(crate) fn text(&mut self, value: &str) -> Result<&'arena str, Error> {
        self.0
            .try_copy_str(value)
            .map_err(|left| Error::CollectValueBytes {
                required: value.len(),
                available: left,
            })
    }

    pub(crate) fn bytes(&mut self, value: &[u8]) -> Result<&'arena [u8], Error> {
        self.0
            .try_copy(value)
            .map_err(|left| Error::CollectValueBytes {
                required: value.len(),
                available: left,
            })
    }

    pub(crate) fn push(&mut self, value: T) -> Result<(), Error> {
        use array::raw::Full;

        self.0.try_push(value).map_err(|failure| match failure {
            Full::Items(left) => Error::CollectRows {
                required: left + 1,
                available: left,
            },
            Full::Bytes(left) => Error::CollectRowBytes {
                required: size_of::<T>(),
                available: left,
            },
        })
    }

    pub(crate) fn finish(self) -> &'arena [T] {
        self.0.finish()
    }
}

const _: () = assert!(size_of::<Retainer<'_, u64>>() == 4 * size_of::<usize>());
