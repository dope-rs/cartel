use crate::{
    client::GeoCoord,
    protocol::parser::{
        Cursor, Key, Node, Occupied,
        frame::{
            Array, Bulk, Reader,
            groups::{Shape, fault::Fault},
            rows::Scan,
        },
        storage::{Coordinate, sealed::Tag},
    },
    value::{
        numeric::{self, Numeric as _},
        reply::Expectation,
    },
};
use std::{cell::Cell, mem::MaybeUninit};

/// Traverses the declared children. Nested projections can resume at the next sibling on failure.
pub(super) struct Members<'a, 's, 'd, const FOLLOW: bool> {
    source: &'a Array<'s, 'd>,
    pub(super) next: Key<Occupied>,
    left: u32,
    count: u32,
}

fn array_len(node: &Node) -> Result<u32, Fault> {
    match node.tag() {
        Tag::Array | Tag::Map | Tag::Set => Ok(node.payload() as u32),
        Tag::Nil => Ok(0),
        _ => Err(Fault::Expected(Expectation::Array, (*node).into())),
    }
}

pub(super) trait Decode<const W: usize>: Sized {
    type Value;
    const EMPTY: Result<Self::Value, Fault>;
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, '_, '_, FOLLOW>,
        len: u32,
    ) -> Result<Self::Value, Fault>;
}

impl<'a, 's, 'd, const FOLLOW: bool> Members<'a, 's, 'd, FOLLOW> {
    pub(super) fn new(source: &'a Array<'s, 'd>, next: Key<Occupied>, len: u32) -> Self {
        Self {
            source,
            next,
            left: len,
            count: 0,
        }
    }

    pub(super) fn decode<const W: usize, D: Decode<W>>(
        reader: &mut Reader<'_, '_, '_>,
        node: &Node,
    ) -> Result<D::Value, Fault> {
        let len = match array_len(node) {
            Ok(0) => return D::EMPTY,
            Err(fault) if FOLLOW => {
                reader.skip::<false>(node.children());
                return Err(fault);
            }
            len => len?,
        };
        let mut members = Members::<FOLLOW>::new(reader.source, node.next(), len);
        let result = D::read::<FOLLOW>(&mut members, len);
        if FOLLOW {
            reader.cursor.next = MaybeUninit::new(members.next);
            reader.cursor.remaining -= members.count;
            reader.skip::<false>(members.left);
        }
        result
    }

    fn take(&mut self) -> (&'a Cell<Node>, Node) {
        let (slot, node) = self.source.nodes.shift(&mut self.next);
        if FOLLOW {
            self.left = self.left - 1 + node.children();
            self.count += 1;
        }
        (slot, node)
    }

    fn number<const STORE: bool>(&mut self) -> Result<f64, Fault> {
        let (slot, node) = self.take();
        let value = super::number(node, &self.source.frame)?;
        if STORE && !matches!(node.tag(), Tag::Double) {
            slot.set(node.with_float(value));
        }
        Ok(value)
    }

    fn scores<K>(&mut self, len: u32) -> Result<Cursor<K>, Fault> {
        let first = self.next;
        let mut node = self.take().1;
        let nested = matches!(node.tag(), Tag::Array);
        if !nested && !len.is_multiple_of(2) {
            return Err(Fault::ArrayMultiple {
                width: 2,
                actual: len as usize,
            });
        }
        let rows = if nested { len } else { len / 2 };
        let mut left = rows;
        loop {
            if nested {
                match (node.tag(), node.payload()) {
                    (Tag::Array, 2) => node = self.take().1,
                    (Tag::Array, len) => return Err(Fault::PairLength(len as u32)),
                    _ => return Err(Fault::Expected(Expectation::Array, node.into())),
                }
            }
            if !matches!(node.tag(), Tag::Bulk) {
                return Err(Fault::Expected(Expectation::Bulk, node.into()));
            }
            self.number::<true>()?;
            left -= 1;
            if left == 0 {
                return Ok(Cursor::new(first, rows));
            }
            node = self.take().1;
        }
    }

    pub(super) fn location<const STORE: bool>(&mut self) -> Result<GeoCoord, Fault> {
        Ok(GeoCoord::new(
            self.number::<STORE>()?,
            self.number::<STORE>()?,
        ))
    }

    pub(super) fn coordinate<const STORE: bool>(&mut self) -> Result<Option<GeoCoord>, Fault> {
        let node = self.take().1;
        match (node.tag(), node.payload()) {
            (Tag::Nil, _) => Ok(None),
            (Tag::Array, 2) => self.location::<STORE>().map(Some),
            (Tag::Array, len) => Err(Fault::PairLength(len as u32)),
            _ => Err(Fault::Expected(Expectation::ArrayOrNil, node.into())),
        }
    }

    pub(super) fn scan_header(&mut self) -> Result<(u64, u32), Fault> {
        let cursor = self.take().1;
        let span = cursor
            .bulk()
            .ok_or_else(|| Fault::Expected(Expectation::ScanCursor, cursor.into()))?;
        let cursor = u64::parse(self.source.slice(span)).map_err(|cause| match cause {
            numeric::Error::Negative(value) => Fault::NegativeCursor(value),
            numeric::Error::Invalid(reason) => Fault::Integer { span, reason },
        })?;
        Ok((cursor, array_len(&self.take().1)?))
    }
}

impl<const W: usize, K: Shape<W>> Decode<W> for K {
    type Value = Cursor<K>;
    const EMPTY: Result<Self::Value, Fault> = Ok(Cursor::empty());
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, '_, '_, FOLLOW>,
        len: u32,
    ) -> Result<Cursor<K>, Fault> {
        const { assert!(W != 0 && W <= u32::MAX as usize) };
        if K::SCORED {
            return members.scores(len);
        }
        if !len.is_multiple_of(W as u32) {
            return Err(Fault::ArrayMultiple {
                width: W,
                actual: len as usize,
            });
        }
        let start = Cursor::new(members.next, len / W as u32);
        for _ in 0..len {
            let node = members.take().1;
            match (node.tag(), K::EXPECTED) {
                (Tag::Bulk, _) | (Tag::Nil, Expectation::BulkOrNil) => {}
                (_, expected) => return Err(Fault::Expected(expected, node.into())),
            }
        }
        Ok(start)
    }
}

impl Decode<2> for Coordinate {
    type Value = Cursor<Self>;
    const EMPTY: Result<Self::Value, Fault> = Ok(Cursor::empty());
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, '_, '_, FOLLOW>,
        len: u32,
    ) -> Result<Self::Value, Fault> {
        let start = Cursor::new(members.next, len);
        for _ in 0..len {
            members.coordinate::<true>()?;
        }
        Ok(start)
    }
}

impl<const W: usize, const N: usize> Decode<2> for Scan<W, N> {
    type Value = (u64, Cursor<Bulk<1>>, [usize; N]);
    const EMPTY: Result<Self::Value, Fault> = Err(Fault::PairLength(0));
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, '_, '_, FOLLOW>,
        len: u32,
    ) -> Result<Self::Value, Fault> {
        if len != 2 {
            return Err(Fault::PairLength(len));
        }
        let (cursor, len) = members.scan_header()?;
        const { assert!(W > 0 && N <= W) };
        let keys = Cursor::new(members.next, len);
        let mut bytes = [0; N];
        for index in 0..len {
            let node = members.take().1;
            let span = node
                .bulk()
                .ok_or_else(|| Fault::Expected(Expectation::Bulk, node.into()))?;
            if let Some(total) = bytes.get_mut(index as usize % W) {
                *total += members.source.slice(span).len();
            }
        }
        Ok((cursor, keys, bytes))
    }
}
