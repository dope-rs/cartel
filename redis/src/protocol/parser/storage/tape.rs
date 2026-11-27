use std::{marker, mem, num};

use crate::protocol::parser;
use crate::protocol::parser::storage::{Array, Batch, Bulk, Cursor, Mismatch, Read, Region};

/// One retained parser tape branded by its port-owned storage.
#[doc(hidden)]
pub struct Tape<'a> {
    pub(in crate::protocol::parser) pool: &'a parser::Pool,
    pub(super) tail: parser::Key<parser::Occupied>,
    pub(super) len: num::NonZero<u32>,
}

impl<'a> Tape<'a> {
    pub(in crate::protocol::parser) const fn len(&self) -> num::NonZero<u32> {
        self.len
    }

    pub(in crate::protocol::parser) fn cursor(&self) -> Cursor {
        Cursor {
            next: self.pool.head(self.tail),
            remaining: self.len.get(),
            state: marker::PhantomData,
        }
    }

    pub(in crate::protocol::parser) fn root(&self) -> Batch<1> {
        Batch {
            next: self.pool.head(self.tail),
            left: self.len,
            state: marker::PhantomData,
        }
    }

    pub(in crate::protocol::parser) fn event(&self, cursor: Cursor) -> Option<Read<parser::Kind>> {
        let batch = cursor.batch::<1>()?;
        let node = self.pool.read(batch.next);
        Some(Read {
            value: node.kind(),
            cursor: batch.finish(node.next()),
        })
    }

    pub(in crate::protocol::parser) fn take(
        &self,
        batch: Batch<1>,
    ) -> Result<Read<parser::Value>, parser::Span> {
        let node = self.pool.read(batch.next);
        let value = node.try_value()?;
        Ok(Read {
            value,
            cursor: batch.finish(node.next()),
        })
    }

    pub(in crate::protocol::parser) fn pair(
        &self,
        batch: Batch<2>,
    ) -> Read<[Result<parser::Value, parser::Span>; 2]> {
        let first = self.pool.read(batch.next);
        let second = self.pool.read(first.next());
        Read {
            value: [first.try_value(), second.try_value()],
            cursor: batch.finish(second.next()),
        }
    }

    pub(in crate::protocol::parser) fn array(&self, batch: Batch<1>) -> Result<Array, Mismatch> {
        let read = self.take(batch).map_err(Mismatch::Server)?;
        array(read.value, read.cursor)
    }

    pub(in crate::protocol::parser) fn scan(
        &self,
        batch: Batch<2>,
    ) -> (Result<parser::Value, parser::Span>, Result<Array, Mismatch>) {
        let read = self.pair(batch);
        let [first, second] = read.value;
        (
            first,
            second
                .map_err(Mismatch::Server)
                .and_then(|value| array(value, read.cursor)),
        )
    }

    pub(super) fn bulks<const N: usize, const W: usize>(
        &self,
        batch: Batch<N, Bulk<W>>,
    ) -> Read<[parser::Span; N], Bulk<W>> {
        let mut next = batch.next;
        let value = [(); N].map(|()| {
            let node = self.pool.read(next);
            next = node.next();
            parser::Span::from_stored(node.payload)
        });
        Read {
            value,
            cursor: batch.finish(next),
        }
    }

    pub(in crate::protocol::parser) fn region<K>(self, array: Array<K>) -> Region<'a, K> {
        Region {
            tape: self,
            start: array.cursor,
            len: array.len,
        }
    }
}

fn array(value: parser::Value, cursor: Cursor) -> Result<Array, Mismatch> {
    let len = match value {
        parser::Value::Array { len } => len,
        parser::Value::Nil => 0,
        actual => return Err(Mismatch::Value(actual)),
    };
    Ok(Array { cursor, len })
}

impl Drop for Tape<'_> {
    fn drop(&mut self) {
        self.pool.release(Some(self.tail));
    }
}

const _: [(); 16] = [(); mem::size_of::<Tape<'_>>()];
