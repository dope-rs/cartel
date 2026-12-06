use crate::protocol::parser::{
    self,
    storage::{Raw, Region},
};
use std::{marker, mem, num};

pub(in crate::protocol::parser) struct Tape<'a> {
    pub(super) pool: mem::MaybeUninit<&'a parser::Pool>,
    pub(super) tail: Option<parser::Key<parser::Occupied>>,
    pub(in crate::protocol::parser) len: u32,
}

impl<'a> Tape<'a> {
    pub(in crate::protocol::parser) fn read(
        &self,
        key: parser::Key<parser::Occupied>,
    ) -> parser::Node {
        // SAFETY: every key comes from this same nonempty child chain; empty
        // cursors cannot yield a key, so their uninitialized pool is never read.
        unsafe { self.pool.assume_init() }.node(key).get()
    }

    pub(in crate::protocol::parser) fn write(
        &self,
        key: parser::Key<parser::Occupied>,
        node: parser::Node,
    ) {
        // SAFETY: validated numeric children keep their same chain and key.
        unsafe { self.pool.assume_init() }.write(key, node);
    }

    pub(in crate::protocol::parser) fn empty() -> Self {
        Self {
            pool: mem::MaybeUninit::uninit(),
            tail: None,
            len: 0,
        }
    }

    pub(in crate::protocol::parser) fn cursor(&self) -> Cursor {
        match self.tail {
            Some(tail) => Cursor::new(self.read(tail).next(), self.len),
            None => Cursor::empty(),
        }
    }

    pub(in crate::protocol::parser) fn event(&self, cursor: &mut Cursor) -> Option<parser::Kind> {
        Some(self.advance(cursor.pop()?).kind())
    }

    pub(in crate::protocol::parser) fn advance(
        &self,
        next: &mut parser::Key<parser::Occupied>,
    ) -> parser::Node {
        let node = self.read(*next);
        *next = node.next();
        node
    }

    pub(in crate::protocol::parser) fn bulks<const N: usize>(
        &self,
        next: &mut parser::Key<parser::Occupied>,
    ) -> [parser::Span; N] {
        [(); N].map(|()| parser::Span(self.advance(next).payload()))
    }

    pub(in crate::protocol::parser) fn scored(
        &self,
        next: &mut parser::Key<parser::Occupied>,
    ) -> (parser::Span, f64) {
        let member = self.advance(next);
        let score = self.advance(next);
        (
            parser::Span(member.payload()),
            f64::from_bits(score.payload()),
        )
    }

    pub(in crate::protocol::parser) fn region<K>(self, start: Cursor<K>) -> Region<'a, K> {
        Region { tape: self, start }
    }
}

const _: [(); 16] = [(); mem::size_of::<Tape<'_>>()];

impl Drop for Tape<'_> {
    fn drop(&mut self) {
        if let Some(tail) = self.tail {
            // SAFETY: a stored tail is minted only with this initialized pool.
            unsafe { self.pool.assume_init() }.release(Some(tail));
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::protocol::parser) struct Cursor<K = Raw> {
    pub(in crate::protocol::parser) next: mem::MaybeUninit<parser::Key<parser::Occupied>>,
    pub(in crate::protocol::parser) remaining: u32,
    pub(in crate::protocol::parser) state: marker::PhantomData<K>,
}

impl<K> Cursor<K> {
    pub(in crate::protocol::parser) fn pop(
        &mut self,
    ) -> Option<&mut parser::Key<parser::Occupied>> {
        let left = num::NonZero::new(self.remaining)?;
        self.remaining = left.get() - 1;
        // SAFETY: positive remaining is created only with a real key from this
        // owner's validated child chain. Empty cursors have remaining zero.
        Some(unsafe { self.next.assume_init_mut() })
    }

    pub(in crate::protocol::parser) fn empty() -> Self {
        Self {
            next: mem::MaybeUninit::uninit(),
            remaining: 0,
            state: marker::PhantomData,
        }
    }

    pub(in crate::protocol::parser) fn new(next: parser::Key<parser::Occupied>, left: u32) -> Self {
        Self {
            next: mem::MaybeUninit::new(next),
            remaining: left,
            state: marker::PhantomData,
        }
    }

    pub(in crate::protocol::parser) fn remaining(&self) -> u32 {
        self.remaining
    }
}

const _: [(); 8] = [(); mem::size_of::<Cursor>()];
