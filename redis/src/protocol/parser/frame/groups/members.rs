use crate::{
    client::GeoCoord,
    protocol::parser::{
        self, Node, Walk,
        frame::{
            self, Bulk, Data, Reader,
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
use o3::depot::queue::indexed::fifo;
use std::{cell::Cell, num::NonZero};

/// Traverses the declared children. Nested projections can resume at the next sibling on failure.
pub(in crate::protocol::parser::frame) struct Members<'r, 'a, 's, 'd, const FOLLOW: bool, M = ()> {
    reader: Walk<'r, 'a, 's, Data<'d>, M>,
    left: u32,
}

pub(in crate::protocol::parser::frame) fn array_len(node: &Node) -> Result<u32, Fault> {
    match node.tag() {
        Tag::Array | Tag::Map | Tag::Set => Ok(node.payload() as u32),
        Tag::Nil => Ok(0),
        _ => Err(Fault::Expected(Expectation::Array, *node)),
    }
}

pub(in crate::protocol::parser::frame) trait Decode<'a, 's, 'd, const W: usize> {
    type Value;
    const EMPTY: Result<Self::Value, Fault>;
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, 'a, 's, 'd, FOLLOW>,
        len: u32,
    ) -> Result<Self::Value, Fault>;
}

impl<'r, 'a, 's, 'd, const FOLLOW: bool> Members<'r, 'a, 's, 'd, FOLLOW> {
    pub(in crate::protocol::parser::frame) fn decode<const W: usize, D: Decode<'a, 's, 'd, W>>(
        reader: Walk<'r, 'a, 's, Data<'d>>,
        node: &Node,
    ) -> Result<D::Value, Fault> {
        let len = match array_len(node) {
            Ok(0) => return D::EMPTY,
            Err(fault) if FOLLOW => {
                parser::skip::<false, _>(reader, node.children());
                return Err(fault);
            }
            len => len?,
        };
        let mut members = Self::new(reader, len);
        let result = D::read::<FOLLOW>(&mut members, len);
        if FOLLOW {
            parser::skip::<false, _>(members.reader, members.left);
        }
        result
    }
}

impl<'r, 'a, 's, 'd, const FOLLOW: bool, M> Members<'r, 'a, 's, 'd, FOLLOW, M> {
    pub(in crate::protocol::parser::frame) fn new(
        reader: Walk<'r, 'a, 's, Data<'d>, M>,
        len: u32,
    ) -> Self {
        Self { reader, left: len }
    }

    fn take(&mut self) -> (&'a Cell<u64>, Node) {
        let Some((tag, slot)) = self.reader.shift() else {
            unreachable!("tape")
        };
        let node = Node::atom(tag, slot.get());
        if FOLLOW {
            self.left = self.left - 1 + node.children();
            *self.reader.state() -= 1;
        }
        (slot, node)
    }

    fn number<const STORE: bool>(&mut self) -> Result<f64, Fault> {
        let (slot, node) = self.take();
        let value = frame::number(node, self.reader.payload())?;
        if STORE && !matches!(node.tag(), Tag::Double) {
            slot.set(value.to_bits());
        }
        Ok(value)
    }

    fn scores(&mut self, len: u32) -> Result<u32, Fault> {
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
                    _ => return Err(Fault::Expected(Expectation::Array, node)),
                }
            }
            if !matches!(node.tag(), Tag::Bulk) {
                return Err(Fault::Expected(Expectation::Bulk, node));
            }
            self.number::<true>()?;
            left -= 1;
            if left == 0 {
                return Ok(rows);
            }
            node = self.take().1;
        }
    }

    pub(in crate::protocol::parser::frame) fn location<const STORE: bool>(
        &mut self,
    ) -> Result<GeoCoord, Fault> {
        Ok(GeoCoord::new(
            self.number::<STORE>()?,
            self.number::<STORE>()?,
        ))
    }

    pub(in crate::protocol::parser::frame) fn coordinate<const STORE: bool>(
        &mut self,
    ) -> Result<Option<GeoCoord>, Fault> {
        let node = self.take().1;
        match (node.tag(), node.payload()) {
            (Tag::Nil, _) => Ok(None),
            (Tag::Array, 2) => self.location::<STORE>().map(Some),
            (Tag::Array, len) => Err(Fault::PairLength(len as u32)),
            _ => Err(Fault::Expected(Expectation::ArrayOrNil, node)),
        }
    }

    fn header(&mut self) -> Result<(u64, u32), Fault> {
        let cursor = scan(self.take().1, self.reader.payload().as_ref())?;
        Ok((cursor, array_len(&self.take().1)?))
    }

    fn keys<const W: usize, const N: usize>(&mut self, len: u32) -> Result<[usize; N], Fault> {
        let width = const {
            assert!(W > 0 && N <= W);
            NonZero::<usize>::MIN.saturating_add(W - 1)
        };
        let mut bytes = [0; N];
        for index in 0..len {
            let node = self.take().1;
            let span = node
                .bulk()
                .ok_or(Fault::Expected(Expectation::Bulk, node))?;
            if N != 0
                && let Some(total) = bytes.get_mut(index as usize % width)
            {
                *total += span.range().len();
            }
        }
        Ok(bytes)
    }
}

impl Members<'_, '_, '_, '_, false, fifo::raw::Marks<2>> {
    pub(in crate::protocol::parser::frame) fn scan<const W: usize, const N: usize>(
        &mut self,
    ) -> Result<(u64, u32, [usize; N]), Fault> {
        let (cursor, len) = self.header()?;
        self.reader.save::<0>();
        Ok((cursor, len, self.keys::<W, N>(len)?))
    }
}

pub(in crate::protocol::parser::frame) fn scan(node: Node, frame: &[u8]) -> Result<u64, Fault> {
    use crate::protocol::parser::Source;
    let span = node
        .bulk()
        .ok_or(Fault::Expected(Expectation::ScanCursor, node))?;
    u64::parse(frame.bytes(span)).map_err(|cause| match cause {
        numeric::Error::Negative(value) => Fault::NegativeCursor(value),
        numeric::Error::Invalid(reason) => Fault::Integer { span, reason },
    })
}

impl<'a, 's, 'd, const W: usize, K: Shape<W>> Decode<'a, 's, 'd, W> for K {
    type Value = u32;
    const EMPTY: Result<Self::Value, Fault> = Ok(0);
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, 'a, 's, 'd, FOLLOW>,
        len: u32,
    ) -> Result<u32, Fault> {
        let width = Bulk::<W>::WIDTH;
        if K::SCORED {
            return members.scores(len);
        }
        if !len.is_multiple_of(width.get()) {
            return Err(Fault::ArrayMultiple {
                width: W,
                actual: len as usize,
            });
        }
        for _ in 0..len {
            let node = members.take().1;
            match (node.tag(), K::EXPECTED) {
                (Tag::Bulk, _) | (Tag::Nil, Expectation::BulkOrNil) => {}
                (_, expected) => return Err(Fault::Expected(expected, node)),
            }
        }
        Ok(len / width)
    }
}

impl<'a, 's, 'd> Decode<'a, 's, 'd, 2> for Coordinate {
    type Value = u32;
    const EMPTY: Result<Self::Value, Fault> = Ok(0);
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, 'a, 's, 'd, FOLLOW>,
        len: u32,
    ) -> Result<Self::Value, Fault> {
        for _ in 0..len {
            members.coordinate::<true>()?;
        }
        Ok(len)
    }
}

impl<'a, 's: 'a, 'd: 'a> Decode<'a, 's, 'd, 2> for Scan {
    type Value = (u64, Reader<'a, 's, 'd>);
    const EMPTY: Result<Self::Value, Fault> = Err(Fault::PairLength(0));
    fn read<const FOLLOW: bool>(
        members: &mut Members<'_, 'a, 's, 'd, FOLLOW>,
        len: u32,
    ) -> Result<Self::Value, Fault> {
        if len != 2 {
            return Err(Fault::PairLength(len));
        }
        let (cursor, len) = members.header()?;
        let keys = Reader {
            cursor: members.reader.cursor().with_state(len),
        };
        members.keys::<1, 0>(len)?;
        Ok((cursor, keys))
    }
}
