use crate::{api::results::Storage, protocol::value::decode, schema};
use o3::alloc::{self, VecExt as _};

mod rows;
pub(super) use rows::Rows;

pub(super) fn owned<T: schema::Row>(mut batch: Storage<'_, '_>) -> Result<Vec<T>, crate::Error> {
    let mut rows = Vec::try_new(batch.usage().values()).map_err(crate::Error::Allocation)?;
    while let Some(front) = batch.front() {
        for row in rows::Frames(front.as_ref().as_slice()) {
            let mut reader = decode::RowReader::for_row::<T>(row)?;
            let value = T::decode_owned(&mut reader)?;
            // SAFETY: the batch's completed row credits bounded this allocation.
            unsafe { alloc::raw::Vacant::new(&mut rows) }.insert(value);
            reader.finish()?;
        }
    }
    Ok(rows)
}
