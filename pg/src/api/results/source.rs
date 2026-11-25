use cartel_core::reply::{self, usage};
use o3::buffer::bytes::bounded;

use crate::{api::traits::sealed::Sealed, port::replies, protocol};

/// Immutable bytes retained by their original storage and accounting owner.
/// Only this crate's owners implement the trait; repeated borrows expose the
/// same bytes and extent for the owner's complete lifetime.
pub trait Payload: Sealed {
    fn wire(&self) -> protocol::Wire<'_>;

    fn as_slice(&self) -> &[u8] {
        self.wire().as_slice()
    }
}

/// One immutable batch and the retirement owner that keeps its entries alive.
/// The sealed implementations retain the same ordered rows through every borrow.
pub trait Batch: Sealed {
    type Iter<'rows>: Iterator<Item = protocol::Wire<'rows>>
    where
        Self: 'rows;

    fn iter(&self) -> Self::Iter<'_>;
    fn usage(&self) -> usage::Usage;
    fn into_owned<T: crate::schema::Project>(self) -> Result<Vec<T>, crate::Error>;
}

struct Frames<'a>(&'a [u8]);

impl<'a> Iterator for Frames<'a> {
    type Item = protocol::Wire<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (header, tail) = self.0.split_first_chunk::<5>()?;
        let length = protocol::frame::declared(header).wrapping_sub(4);
        // SAFETY: Complete::collected admitted this entire frame in the same immutable
        // run. Its body is within tail and inherits the run's u32 extent.
        let row = unsafe {
            let (body, next) = tail.split_at_unchecked(length as usize);
            self.0 = next;
            bounded::raw::Input::new(body)
        };
        Some(protocol::Wire::from_raw(row))
    }
}

pub struct Rows<'a, 'd> {
    groups: reply::BatchIter<'a, replies::Row<'d>>,
    frames: Frames<'a>,
}

impl<'a, 'd> Iterator for Rows<'a, 'd> {
    type Item = protocol::Wire<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(row) = self.frames.next() {
                return Some(row);
            }
            self.frames = Frames(self.groups.next()?.as_slice());
        }
    }
}

impl<'port, 'd: 'port> Batch
    for reply::Batch<'port, 'd, replies::Row<'d>, replies::ReplyFailure<'d>, replies::Tag<'d>>
{
    type Iter<'rows>
        = Rows<'rows, 'd>
    where
        Self: 'rows;

    fn iter(&self) -> Self::Iter<'_> {
        Rows {
            groups: self.iter(),
            frames: Frames(&[]),
        }
    }

    #[inline]
    fn usage(&self) -> usage::Usage {
        self.usage()
    }

    fn into_owned<T: crate::schema::Project>(mut self) -> Result<Vec<T>, crate::Error> {
        use crate::protocol::value::decode;
        use o3::alloc::VecExt as _;
        let mut rows = Vec::try_new(self.usage().values().get())
            .map_err(crate::Error::Allocation)?;
        while let Some(front) = self.front() {
            let result = 'decode: {
                for row in Frames(front.as_ref().as_slice()) {
                    let mut reader = match decode::RowReader::for_row::<T>(row) {
                        Ok(reader) => reader,
                        Err(error) => break 'decode Err(error),
                    };
                    let value = match reader.project_owned::<T>() {
                        Ok(value) => value,
                        Err(error) => break 'decode Err(error),
                    };
                    // SAFETY: the completed batch's value credits bound all initialized appends.
                    let insert = unsafe { o3::alloc::raw::Vacant::new(&mut rows) };
                    insert.insert(value);
                    if let Err(error) = reader.finish() {
                        break 'decode Err(error);
                    }
                }
                Ok(())
            };
            drop(front);
            result?;
        }
        Ok(rows)
    }
}
