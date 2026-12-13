use crate::protocol::parser::frame;
use cartel_core::reply::retain;
use o3::depot::queue::pool::fair::credit;
use std::mem;

pub enum VisitError<B, E, D> {
    Value { value: B, error: E },
    Domain(D),
}

pub struct Rejected<'arena, 'region, E> {
    pub(crate) frame: (
        frame::Selected<'region, 2>,
        Option<credit::DataEdge<'arena, 'region, retain::Wake<'region>, true>>,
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
        mem::size_of::<frame::Scores<'_, '_, '_>>()
            == mem::size_of::<frame::Groups<'_, '_, '_, 2, frame::Scored>>()
    );
    assert!(
        mem::size_of::<Option<frame::Scores<'_, '_, '_>>>()
            == mem::size_of::<frame::Scores<'_, '_, '_>>()
    );
};
