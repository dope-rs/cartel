use crate::protocol::parser::frame;
use o3::depot::array;

/// Selects a statically bounded member or an application error.
#[derive(Debug)]
pub struct Select<E, D, const N: usize>(Result<(array::Vacancy<N>, E), D>);

impl<E, D, const N: usize> Select<E, D, N> {
    pub const fn at<const I: usize>(error: E) -> Self {
        let index = array::Vacancy::<N>::at::<I>();
        Self(Ok((index, error)))
    }

    pub const fn domain(error: D) -> Self {
        const { assert!(N != 0 && N <= u32::MAX as usize) };
        Self(Err(error))
    }

    pub fn into_result(self) -> Result<(array::Vacancy<N>, E), D> {
        self.0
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
    assert!(
        size_of::<frame::Exact<'_, '_, '_, 2>>()
            == size_of::<frame::Reply<'_, '_, '_>>() + size_of::<usize>()
    );
};
