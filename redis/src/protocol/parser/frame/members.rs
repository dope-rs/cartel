use crate::{
    protocol::parser::{
        Cursor, Key, Kind, Node, Occupied,
        frame::{
            Array, Bulk, Reader,
            groups::{Shape, fault::Fault},
            rows::Scan,
        },
        storage::Coordinate,
    },
    value::{
        numeric::{self, Numeric as _},
        reply::Expectation,
    },
};
use std::mem::MaybeUninit;

/// Traverses the declared children. Nested projections can resume at the next sibling on failure.
pub(super) struct Members<'a, 's, 'd, const FOLLOW: bool> {
    source: &'a Array<'s, 'd>,
    next: Key<Occupied>,
    left: u32,
    count: u32,
}

pub(super) trait Decode<const W: usize> {
    type Value;
    fn empty() -> Result<Self::Value, Fault>;
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, '_, '_, FOLLOW>,
        len: u32,
    ) -> Result<Self::Value, Fault>;
}

impl<const FOLLOW: bool> Members<'_, '_, '_, FOLLOW> {
    pub(super) fn decode<const W: usize, D: Decode<W>>(
        reader: &mut Reader<'_, '_, '_>,
        len: u32,
    ) -> Result<D::Value, Fault> {
        if len == 0 {
            return D::empty();
        }
        let mut input = reader.cursor;
        let Some(next) = input.pop() else {
            unreachable!("arity")
        };
        let mut members = Members {
            source: reader.source,
            next: *next,
            left: len,
            count: len,
        };
        let result = D::read::<FOLLOW>(&mut members, len);
        if FOLLOW {
            if result.is_err() {
                while members.left != 0 {
                    members.take();
                }
            }
            reader.cursor.next = MaybeUninit::new(members.next);
            reader.cursor.remaining -= members.count;
        }
        result
    }

    fn take(&mut self) -> (Key<Occupied>, Node) {
        let key = self.next;
        let node = self.source.nodes.advance(&mut self.next);
        if FOLLOW {
            self.left -= 1;
            if let Kind::Array(children) = node.kind() {
                self.left += children;
                self.count += children;
            }
        }
        (key, node)
    }

    fn start<K>(&self, len: u32) -> Cursor<K> {
        Cursor::new(self.next, len)
    }

    fn number(&mut self) -> Result<(), Fault> {
        let (key, node) = self.take();
        self.source
            .nodes
            .write(key, node.with_float(self.source.number(node.kind())?));
        Ok(())
    }
}

impl<const W: usize, K: Shape<W>> Decode<W> for K {
    type Value = Cursor<K>;
    fn empty() -> Result<Self::Value, Fault> {
        Ok(Cursor::empty())
    }
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, '_, '_, FOLLOW>,
        len: u32,
    ) -> Result<Cursor<K>, Fault> {
        const { assert!(W != 0 && W <= u32::MAX as usize) };
        if !len.is_multiple_of(W as u32) {
            return Err(Fault::ArrayMultiple {
                width: W,
                actual: len as usize,
            });
        }
        let rows = len / W as u32;
        let start = members.start(rows);
        for _ in 0..if K::SCORED { rows } else { len } {
            match members.take().1.kind() {
                Kind::Bulk(_) => {}
                Kind::Nil if K::NIL => {}
                other => return Err(Fault::expected(K::EXPECTED, other)),
            }
            if K::SCORED {
                members.number()?;
            }
        }
        Ok(start)
    }
}

impl Decode<2> for Coordinate {
    type Value = Cursor<Self>;
    fn empty() -> Result<Self::Value, Fault> {
        Ok(Cursor::empty())
    }
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, '_, '_, FOLLOW>,
        len: u32,
    ) -> Result<Self::Value, Fault> {
        let start = members.start(len);
        for _ in 0..len {
            match members.take().1.kind() {
                Kind::Nil => continue,
                Kind::Array(2) => {}
                Kind::Array(len) => {
                    return Err(Fault::ArrayLength {
                        expected: 2,
                        actual: len as usize,
                    });
                }
                other => return Err(Fault::expected(Expectation::ArrayOrNil, other)),
            }
            members.number()?;
            members.number()?;
        }
        Ok(start)
    }
}

impl Decode<2> for Scan {
    type Value = (u64, Cursor<Bulk<1>>);
    fn empty() -> Result<Self::Value, Fault> {
        Err(Fault::ArrayLength {
            expected: 2,
            actual: 0,
        })
    }
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, '_, '_, FOLLOW>,
        len: u32,
    ) -> Result<Self::Value, Fault> {
        if len != 2 {
            return Err(Fault::ArrayLength {
                expected: 2,
                actual: len as usize,
            });
        }
        let span = match members.take().1.kind() {
            Kind::Bulk(span) => span,
            other => return Err(Fault::expected(Expectation::ScanCursor, other)),
        };
        let cursor = u64::parse(members.source.slice(span)).map_err(|cause| match cause {
            numeric::Error::Negative(value) => Fault::NegativeCursor(value),
            numeric::Error::Invalid(reason) => Fault::Integer { span, reason },
        })?;
        let keys = match members.take().1.kind() {
            Kind::Array(len) => Bulk::<1>::read(members, len)?,
            Kind::Nil => Cursor::empty(),
            other => return Err(Fault::expected(Expectation::Array, other)),
        };
        Ok((cursor, keys))
    }
}

pub(super) fn decode<const W: usize, D: Decode<W>>(
    reader: &mut Reader<'_, '_, '_>,
    len: u32,
    follow: bool,
) -> Result<D::Value, Fault> {
    if follow {
        Members::<true>::decode::<W, D>(reader, len)
    } else {
        Members::<false>::decode::<W, D>(reader, len)
    }
}
