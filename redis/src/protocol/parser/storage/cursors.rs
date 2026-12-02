use crate::protocol::parser;
use std::{marker, mem};

#[derive(Clone, Copy)]
pub(in crate::protocol::parser) struct Cursor<K = super::Raw> {
    pub(in crate::protocol::parser) next: mem::MaybeUninit<parser::Key<parser::Occupied>>,
    pub(in crate::protocol::parser) remaining: u32,
    pub(in crate::protocol::parser) state: marker::PhantomData<K>,
}

pub(in crate::protocol::parser) struct Array {
    pub(in crate::protocol::parser) next: mem::MaybeUninit<parser::Key<parser::Occupied>>,
    pub(in crate::protocol::parser) len: u32,
}

impl<K> Cursor<K> {
    pub(in crate::protocol::parser) fn empty() -> Self {
        Self {
            next: mem::MaybeUninit::uninit(),
            remaining: 0,
            state: marker::PhantomData,
        }
    }

    pub(in crate::protocol::parser) fn new(
        next: parser::Key<parser::Occupied>,
        remaining: u32,
    ) -> Self {
        Self {
            next: mem::MaybeUninit::new(next),
            remaining,
            state: marker::PhantomData,
        }
    }

    pub(in crate::protocol::parser) fn remaining(&self) -> u32 {
        self.remaining
    }
}

const _: [(); 8] = [(); std::mem::size_of::<Cursor>()];
