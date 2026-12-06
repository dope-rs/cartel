use crate::protocol::parser::frame;
use o3::depot::array;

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

const _: () = {
    assert!(
        size_of::<frame::Groups<'_, '_, '_, 1>>()
            == size_of::<frame::Reply<'_, '_, '_>>() + size_of::<usize>() + 8
    );
    assert!(
        size_of::<Option<frame::Groups<'_, '_, '_, 1>>>()
            == size_of::<frame::Groups<'_, '_, '_, 1>>()
    );
    assert!(
        size_of::<frame::Groups<'_, '_, '_, 1, frame::Maybe>>()
            == size_of::<frame::Groups<'_, '_, '_, 1>>()
    );
    assert!(
        size_of::<Option<frame::Groups<'_, '_, '_, 1, frame::Maybe>>>()
            == size_of::<frame::Groups<'_, '_, '_, 1, frame::Maybe>>()
    );
    assert!(size_of::<frame::Exact<'_, '_, '_, 2>>() == size_of::<frame::Groups<'_, '_, '_, 1>>());
};
