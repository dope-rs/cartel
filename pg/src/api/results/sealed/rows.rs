use crate::{
    api::results::CollectError,
    port::replies,
    protocol::{self, frame, value::decode},
    schema,
};
use cartel_core::reply::{self, usage};
use decode::plans::{Decoder, WireDecoder as _};
use o3::{
    alloc::{self, VecExt as _},
    buffer::bytes::bounded,
};
use std::marker::PhantomData;

type Storage<'port, 'd> = reply::Batch<
    'port,
    'd,
    crate::ReplyRow<'d>,
    usage::Counted,
    replies::ReplyFailure<'d>,
    replies::Tag<'d>,
>;

/// Completed rows retaining their original batch and retirement owner.
pub struct Collection<'port, 'd, T> {
    batch: Storage<'port, 'd>,
    marker: PhantomData<fn() -> T>,
}

impl<'port, 'd, T: schema::Row> Collection<'port, 'd, T> {
    pub const ROW_OVERHEAD: usize = decode::RowReader::overhead::<T>();

    pub(crate) const unsafe fn new(batch: Storage<'port, 'd>) -> Self {
        Self {
            batch,
            marker: PhantomData,
        }
    }

    pub fn iter<'rows>(&'rows self) -> impl Iterator<Item = Result<T::View<'rows>, crate::Error>> {
        Self::views(self.batch.iter())
    }

    pub fn usage(&self) -> usage::Usage {
        self.batch.usage()
    }

    pub fn view<'rows>(
        &'rows self,
    ) -> (
        usage::Usage,
        impl Iterator<Item = Result<T::View<'rows>, crate::Error>>,
    ) {
        let (usage, groups) = self.batch.view();
        (usage, Self::views(groups))
    }

    fn views<'a>(
        groups: impl Iterator<Item = &'a crate::ReplyRow<'d>>,
    ) -> impl Iterator<Item = Result<T::View<'a>, crate::Error>>
    where
        'd: 'a,
    {
        groups
            .flat_map(|group| Rows(group.as_slice()))
            .map(<T::Decoder as Decoder<T>>::Raw::read)
    }

    pub fn collect<'rows, const MAX: usize, const EXTRA: usize>(
        &'rows self,
        extra: [T::View<'rows>; EXTRA],
    ) -> Result<(usage::Usage, Vec<T::View<'rows>>), CollectError> {
        const { assert!(MAX.checked_add(EXTRA).is_some()) };
        let (usage, groups) = self.batch.view();
        let count = usage.values();
        let mut values = Vec::new();
        let admit = if count > MAX {
            Err(CollectError::Limit {
                actual: count,
                maximum: MAX,
            })
        } else {
            values
                .try_reserve_exact(count + EXTRA)
                .map_err(CollectError::Allocation)
        };
        if let Err(cause) = admit {
            Self::views(groups)
                .try_for_each(|row| row.map(drop))
                .map_err(CollectError::Decode)?;
            return Err(cause);
        }
        for group in groups {
            for bytes in Rows(group.as_slice()) {
                let row =
                    <T::Decoder as Decoder<T>>::Raw::read(bytes).map_err(CollectError::Decode)?;
                // SAFETY: completed row credits count exactly the frames in this loan.
                unsafe { alloc::raw::Vacant::new(&mut values) }.insert(row);
            }
        }
        for row in extra {
            // SAFETY: the same exclusive allocation also reserved EXTRA slots.
            unsafe { alloc::raw::Vacant::new(&mut values) }.insert(row);
        }
        Ok((usage, values))
    }

    pub fn len(&self) -> usize {
        self.usage().values()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn validate(mut self) -> Result<(), crate::Error> {
        while let Some(front) = self.batch.front() {
            for row in Rows(front.as_ref().as_slice()) {
                decode::RowReader::for_row::<T>(row)?.validate::<T>()?;
            }
        }
        Ok(())
    }

    pub fn into_owned(mut self) -> Result<Vec<T>, crate::Error> {
        let mut rows = Vec::try_new(self.usage().values()).map_err(crate::Error::Allocation)?;
        while let Some(front) = self.batch.front() {
            for row in Rows(front.as_ref().as_slice()) {
                let mut reader = decode::RowReader::for_row::<T>(row)?;
                let value = T::decode_owned(&mut reader)?;
                // SAFETY: the batch's completed row credits bounded this allocation.
                unsafe { alloc::raw::Vacant::new(&mut rows) }.insert(value);
                reader.finish().map_err(crate::Error::Protocol)?;
            }
        }
        Ok(rows)
    }
}

struct Rows<'a>(&'a [u8]);

impl<'a> Iterator for Rows<'a> {
    type Item = protocol::Wire<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (header, tail) = self.0.split_first_chunk::<5>()?;
        let length = frame::declared(header).wrapping_sub(4);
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
