use crate::{
    Path,
    api::{results::CollectError, task::sealed::Received},
    port::{Read, replies},
    protocol::value::decode,
    schema::{self, result},
};
use cartel_core::reply::{self, usage};
use decode::plans::{Decoder, WireDecoder as _};
use dope_fiber::task::context::Context;
use o3::alloc;
use std::{
    marker::PhantomData,
    task::{Poll, ready},
};

type Storage<'port, 'd, const ID: u8> = reply::Batch<
    'port,
    'd,
    crate::ReplyRow<'d>,
    usage::Counted,
    replies::ReplyFailure<'d>,
    replies::Tag<'d, ID>,
    Path<ID>,
>;

/// Completed rows retaining their original batch and retirement owner.
pub struct Collection<'port, 'd, T, const ID: u8 = 0> {
    batch: Storage<'port, 'd, ID>,
    marker: PhantomData<fn() -> T>,
}

#[doc(hidden)]
pub struct ExtractAll<T>(PhantomData<fn() -> T>);

impl<'port, 'd: 'port, T: schema::Row, const ID: u8> Read<'port, 'd, ID> for ExtractAll<T> {
    type Row = T;
    type Shape = result::Rows;
    type Output = Collection<'port, 'd, T, ID>;

    fn read<D, B, G: Copy, A>(
        mut active: Received<'_, 'port, 'd, D, B, Self, G, ID, A>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<Self::Output, crate::reply::Error<'d, ID>>> {
        let wake = cx.completion();
        let result = ready!(active.complete().poll_all(cx.region_token(), Some(wake)));
        active.collected();
        Poll::Ready(Ok(Collection {
            batch: result?,
            marker: PhantomData,
        }))
    }
}

impl<'port, 'd, T: schema::Row, const ID: u8> Collection<'port, 'd, T, ID> {
    pub const ROW_OVERHEAD: usize = decode::RowReader::overhead::<T>();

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
            .flat_map(replies::Row::rows)
            .map(<T::Decoder as Decoder<T>>::Raw::read)
    }

    pub fn collect<'rows, const MAX: usize, const EXTRA: usize>(
        &'rows self,
        extra: [T::View<'rows>; EXTRA],
    ) -> Result<(usage::Usage, Vec<T::View<'rows>>), CollectError> {
        const { assert!(MAX.checked_add(EXTRA).is_some()) };
        let (usage, mut rows) = self.view();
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
            rows.try_for_each(|row| row.map(drop))
                .map_err(CollectError::Decode)?;
            return Err(cause);
        }
        for row in rows {
            let row = row.map_err(CollectError::Decode)?;
            // SAFETY: completed row credits count exactly the frames in this loan.
            alloc::raw::Vacant::new(&mut values).insert(row);
        }
        for row in extra {
            // SAFETY: the same exclusive allocation also reserved EXTRA slots.
            alloc::raw::Vacant::new(&mut values).insert(row);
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
            for row in front.as_ref().rows() {
                decode::RowReader::for_row::<T>(row)?.validate::<T>()?;
            }
        }
        Ok(())
    }

    pub fn into_owned(mut self) -> Result<Vec<T>, crate::Error> {
        let mut rows = alloc::Global
            .try_vec(self.usage().values())
            .map_err(crate::Error::Allocation)?;
        while let Some(front) = self.batch.front() {
            for row in front.as_ref().rows() {
                let mut reader = decode::RowReader::for_row::<T>(row)?;
                let value = T::decode_owned(&mut reader)?;
                // SAFETY: the batch's completed row credits bounded this allocation.
                alloc::raw::Vacant::new(&mut rows).insert(value);
                reader.finish().map_err(crate::Error::Protocol)?;
            }
        }
        Ok(rows)
    }
}
