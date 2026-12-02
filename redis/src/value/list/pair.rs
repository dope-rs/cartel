use crate::protocol::parser::frame::raw;
use cartel_core::reply::retain;
use std::mem;

pub enum VisitError<B, E, D> {
    Value { value: B, error: E },
    Domain(D),
}

pub struct Rejected<'arena, 'region, E> {
    pub(crate) frame: (
        raw::Selected<'region, 2>,
        Option<retain::Bytes<'arena, 'region>>,
    ),
    pub(crate) index: usize,
    pub(crate) error: E,
}

impl<E> Rejected<'_, '_, E> {
    pub fn index(&self) -> usize {
        self.index
    }

    pub fn error(&self) -> &E {
        &self.error
    }

    pub fn values(&self) -> (&[u8], &[u8]) {
        let [first, second] = self.frame.0.values();
        (first, second)
    }
}

const _: [(); mem::size_of::<raw::Groups<'_, '_, '_, 1>>()] =
    [(); mem::size_of::<raw::Groups<'_, '_, '_, 2, raw::Scored>>()];
const _: [(); mem::size_of::<raw::Groups<'_, '_, '_, 1>>()] =
    [(); mem::size_of::<Option<raw::Groups<'_, '_, '_, 2, raw::Scored>>>()];
const _: () = {
    assert!(
        mem::size_of::<raw::Groups<'_, '_, '_, 2, raw::Scored<true>>>()
            == mem::size_of::<raw::Groups<'_, '_, '_, 2, raw::Scored>>()
    );
    assert!(
        mem::size_of::<Option<raw::Groups<'_, '_, '_, 2, raw::Scored<true>>>>()
            == mem::size_of::<raw::Groups<'_, '_, '_, 2, raw::Scored<true>>>()
    );
};
