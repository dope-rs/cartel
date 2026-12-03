use crate::protocol::parser::frame;
use cartel_core::reply::retain;
use std::mem;

pub enum VisitError<B, E, D> {
    Value { value: B, error: E },
    Domain(D),
}

pub struct Rejected<'arena, 'region, E> {
    pub(crate) frame: (
        frame::Selected<'region, 2>,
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

const _: [(); mem::size_of::<frame::Groups<'_, '_, '_, 1>>()] =
    [(); mem::size_of::<frame::Groups<'_, '_, '_, 2, frame::Scored>>()];
const _: [(); mem::size_of::<frame::Groups<'_, '_, '_, 1>>()] =
    [(); mem::size_of::<Option<frame::Groups<'_, '_, '_, 2, frame::Scored>>>()];
const _: () = {
    assert!(
        mem::size_of::<frame::Groups<'_, '_, '_, 2, frame::Scored<true>>>()
            == mem::size_of::<frame::Groups<'_, '_, '_, 2, frame::Scored>>()
    );
    assert!(
        mem::size_of::<Option<frame::Groups<'_, '_, '_, 2, frame::Scored<true>>>>()
            == mem::size_of::<frame::Groups<'_, '_, '_, 2, frame::Scored<true>>>()
    );
};
