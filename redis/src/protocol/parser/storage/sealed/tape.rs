use crate::protocol::parser::{self, Span, storage::sealed::Tag};
use std::{cell::Cell, marker, mem, num};

pub(in crate::protocol::parser) struct Tape<'a> {
    pub(super) pool: mem::MaybeUninit<&'a parser::Pool>,
    pub(super) ends: Option<parser::Ends>,
}

impl<'a> Tape<'a> {
    pub(in crate::protocol::parser) fn into_ends(mut self) -> Option<parser::Ends> {
        self.ends.take()
    }
    fn node(&self, key: parser::Key<parser::Occupied>) -> &Cell<parser::Node> {
        // SAFETY: every key comes from this same nonempty child chain; empty
        // cursors cannot yield a key, so their uninitialized pool is never read.
        unsafe { self.pool.assume_init() }.node(key)
    }

    pub(in crate::protocol::parser) fn empty() -> Self {
        Self {
            pool: mem::MaybeUninit::uninit(),
            ends: None,
        }
    }

    pub(in crate::protocol::parser) fn first(&self) -> Option<parser::Key<parser::Occupied>> {
        Some(self.ends.as_ref()?.first)
    }

    pub(in crate::protocol::parser) fn cursor(&self, len: u32) -> Cursor {
        match self.first() {
            Some(first) => Cursor::new(first, len),
            None => Cursor::empty(),
        }
    }

    pub(in crate::protocol::parser) fn pop(&self, cursor: &mut Cursor) -> Option<parser::Node> {
        Some(self.advance(cursor.pop()?))
    }

    pub(in crate::protocol::parser) fn skip<const ERRORS: bool>(
        &self,
        cursor: &mut Cursor,
        mut left: u32,
    ) -> Option<(Span, u32)> {
        while left != 0
            && let Some(node) = self.pop(cursor)
        {
            left -= 1;
            if ERRORS && matches!(node.tag(), Tag::Error) {
                return Some((Span(node.payload()), left));
            }
            left += node.children();
        }
        None
    }

    pub(in crate::protocol::parser) fn advance(
        &self,
        next: &mut parser::Key<parser::Occupied>,
    ) -> parser::Node {
        self.shift(next).1
    }

    pub(in crate::protocol::parser) fn shift(
        &self,
        next: &mut parser::Key<parser::Occupied>,
    ) -> (&Cell<parser::Node>, parser::Node) {
        let slot = self.node(*next);
        let node = slot.get();
        *next = node.next();
        (slot, node)
    }

    pub(in crate::protocol::parser) fn bulks<const N: usize>(
        &self,
        next: &mut parser::Key<parser::Occupied>,
    ) -> [parser::Span; N] {
        [(); N].map(|()| parser::Span(self.advance(next).payload()))
    }

    pub(in crate::protocol::parser) fn try_bulks<const N: usize>(
        &self,
        next: &mut parser::Key<parser::Occupied>,
    ) -> Result<[parser::Span; N], parser::Node> {
        let mut spans = [parser::Span(0); N];
        for span in &mut spans {
            let node = self.advance(next);
            *span = node.bulk().ok_or(node)?;
        }
        Ok(spans)
    }

    pub(in crate::protocol::parser) fn scored(
        &self,
        next: &mut parser::Key<parser::Occupied>,
    ) -> (parser::Span, f64) {
        let first = self.advance(next);
        let member = if matches!(first.tag(), Tag::Array) {
            self.advance(next)
        } else {
            first
        };
        let score = self.advance(next);
        (
            parser::Span(member.payload()),
            f64::from_bits(score.payload()),
        )
    }
}

const _: [(); 16] = [(); mem::size_of::<Tape<'_>>()];

impl Drop for Tape<'_> {
    fn drop(&mut self) {
        if let Some(ends) = &self.ends {
            // SAFETY: The endpoints were minted with this initialized pool.
            unsafe { self.pool.assume_init() }.release(Some(ends));
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::protocol::parser) struct Cursor<K = ()> {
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

    pub(in crate::protocol::parser) const fn empty() -> Self {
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

    pub(in crate::protocol::parser) fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.remaining as usize;
        (len, Some(len))
    }
}

const _: [(); 8] = [(); mem::size_of::<Cursor>()];
