use crate::protocol::parser::{frame, storage};
use crate::value::{self, reply};
use cartel_core::reply::retain;
use o3::{depot::array, mem};
use std::iter;

pub use frame::{ExactRow, PendingRow, Row, SelectedPending as Pending};

pub struct Rejected<B, E> {
    pub value: B,
    pub error: E,
}

/// A retained bulk array with one validated, nonzero row width.
pub struct Groups<'s, 'arena, 'region, const W: usize>(
    pub(crate)  retain::Retained<
        'arena,
        'region,
        frame::Stored<'s, 'region, storage::Region<'s, storage::Bulk<W>>>,
    >,
);

impl<'s, 'arena, 'region, const W: usize> Groups<'s, 'arena, 'region, W> {
    pub fn len(&self) -> usize {
        self.0.value().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = [&[u8]; W]> + iter::FusedIterator {
        self.0.value().iter()
    }
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 1> {
    pub fn try_chunks<const N: usize>(
        self,
    ) -> Result<Groups<'s, 'arena, 'region, N>, mem::Rejected<Self, storage::Length>> {
        let (stored, keep) = self.0.into_parts();
        match stored.try_chunks::<N>() {
            Ok(stored) => Ok(Groups(retain::Retained::new(stored, keep))),
            Err(rejected) => Err(rejected.map(|stored| Self(retain::Retained::new(stored, keep)))),
        }
    }

    pub fn try_exact<const N: usize>(
        self,
    ) -> Result<Exact<'s, 'arena, 'region, N>, mem::Rejected<Self, storage::Length>> {
        let (stored, keep) = self.0.into_parts();
        match stored.try_exact::<N>() {
            Ok(stored) => Ok(Exact(retain::Retained::new(stored, keep))),
            Err(rejected) => Err(rejected.map(|stored| Self(retain::Retained::new(stored, keep)))),
        }
    }
}

/// A validated bulk-string array whose members may be nil.
pub struct Optional<'s, 'arena, 'region>(
    pub(crate)  retain::Retained<
        'arena,
        'region,
        frame::Stored<'s, 'region, storage::Region<'s, storage::Maybe>>,
    >,
);

impl<'s, 'arena, 'region> Optional<'s, 'arena, 'region> {
    pub fn len(&self) -> usize {
        self.0.value().len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.value().len() == 0
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = Option<&[u8]>> {
        self.0.value().iter()
    }

    pub fn try_array<const N: usize>(
        &self,
    ) -> Result<[Option<&[u8]>; N], reply::Decode<value::Bytes<'arena, 'region>>> {
        self.0
            .value()
            .try_array::<N>()
            .map_err(|error| reply::Decode::ArrayLength {
                expected: N,
                actual: error.actual,
            })
    }
}

/// One retained bulk batch carrying its exact cardinality.
pub struct Exact<'s, 'arena, 'region, const N: usize>(
    pub(crate) retain::Retained<'arena, 'region, frame::Stored<'s, 'region, storage::Exact<'s, N>>>,
);

#[derive(Debug)]
pub(crate) enum Selection<E, D, const N: usize> {
    Value { index: array::Vacancy<N>, error: E },
    Domain(D),
}

/// Selects a statically bounded member or an application error.
#[derive(Debug)]
pub struct Select<E, D, const N: usize>(pub(crate) Selection<E, D, N>);

impl<E, D, const N: usize> Select<E, D, N> {
    pub const fn at<const I: usize>(error: E) -> Self {
        let index = array::Vacancy::<N>::at::<I>();
        Self(Selection::Value { index, error })
    }

    pub const fn domain(error: D) -> Self {
        const { assert!(N != 0 && N <= u32::MAX as usize) };
        Self(Selection::Domain(error))
    }
}

impl<'s, 'arena, 'region, const N: usize> Exact<'s, 'arena, 'region, N> {
    pub fn as_array(&self) -> [&[u8]; N] {
        self.0.value().array()
    }
}

const _: () = {
    assert!(size_of::<Groups<'_, '_, '_, 1>>() == 10 * size_of::<usize>());
    assert!(size_of::<Option<Groups<'_, '_, '_, 1>>>() == 10 * size_of::<usize>());
    assert!(size_of::<Optional<'_, '_, '_>>() == 10 * size_of::<usize>());
    assert!(size_of::<Option<Optional<'_, '_, '_>>>() == 10 * size_of::<usize>());
    assert!(
        size_of::<Exact<'_, '_, '_, 2>>() + size_of::<usize>()
            == size_of::<Groups<'_, '_, '_, 1>>()
    );
};
