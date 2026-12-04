use std::mem;

use crate::protocol::parser;
use crate::protocol::parser::storage::{Cursor, Region};

pub struct Tape<'a> {
    pub(in crate::protocol::parser) pool: mem::MaybeUninit<&'a parser::Pool>,
    pub(in crate::protocol::parser) tail: Option<parser::Key<parser::Occupied>>,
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
        unsafe { self.pool.assume_init() }.node(key).set(node);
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
        let next = cursor.pop()?;
        let node = self.read(*next);
        *next = node.next();
        Some(node.kind())
    }

    pub(in crate::protocol::parser) fn bulks<const N: usize>(
        &self,
        next: &mut parser::Key<parser::Occupied>,
    ) -> [parser::Span; N] {
        [(); N].map(|()| {
            let node = self.read(*next);
            *next = node.next();
            parser::Span::from_stored(node.payload())
        })
    }

    pub(in crate::protocol::parser) fn optionals<const N: usize>(
        &self,
        next: &mut parser::Key<parser::Occupied>,
    ) -> [Option<parser::Span>; N] {
        [(); N].map(|()| {
            let node = self.read(*next);
            *next = node.next();
            node.maybe_span()
        })
    }

    pub(in crate::protocol::parser) fn scored(
        &self,
        next: &mut parser::Key<parser::Occupied>,
    ) -> (parser::Span, f64) {
        let member = self.read(*next);
        let score = self.read(member.next());
        *next = score.next();
        (
            parser::Span::from_stored(member.payload()),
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
