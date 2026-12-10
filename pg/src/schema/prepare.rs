use std::marker::PhantomData;

use crate::{
    protocol::{Reason, encode},
    schema::{
        self, FrameLengths, desc,
        groups::{self, Layout, List, Statements},
        result,
    },
};

pub(super) const PROBE: &[u8] = &{
    const SQL: &str = "SELECT NULL::ltree";
    const LENGTHS: FrameLengths = const {
        match groups::statement_lengths(schema::LTREE_PROBE_NAME, SQL, &[]) {
            Ok(value) => value,
            Err(_) => panic!("probe"),
        }
    };
    let mut bytes = [0; groups::wire_size(LENGTHS)];
    write_statement(&mut bytes, schema::LTREE_PROBE_NAME, SQL, &[], LENGTHS);
    bytes
};

#[derive(Clone, Copy)]
struct Reply<'a> {
    param_oids: &'a [u32],
    result: result::Kind,
}

/// Exact, compile-time PostgreSQL preparation workload for one query set.
pub struct Prepare<'a, I> {
    wire: &'a [u8],
    replies: &'a [Reply<'a>],
    set: PhantomData<fn(I) -> I>,
}

impl<'a, I: schema::QuerySet> Prepare<'a, I> {
    const LAYOUT: Layout = const {
        match I::Groups::LAYOUT {
            Ok(layout) => layout,
            Err(_) => panic!("prepare"),
        }
    };
    pub const QUERIES: usize = Self::LAYOUT.queries as usize;

    /// Computes the static wire bound; overflow fails compilation.
    pub const fn size() -> usize {
        Self::LAYOUT.bytes
    }

    const fn try_build<const B: usize, const N: usize>()
    -> Result<([u8; B], [Reply<'a>; N]), encode::Error> {
        let layout = Self::LAYOUT;
        if B != layout.bytes {
            return Err(encode::Error::PreparationSize {
                expected: layout.bytes,
                actual: B,
            });
        }
        if N != layout.queries as usize {
            return Err(encode::Error::PreparationSize {
                expected: layout.queries as usize,
                actual: N,
            });
        }
        let mut bytes = [0; B];
        let mut replies = [Reply {
            param_oids: &[],
            result: result::Kind::Command,
        }; N];
        let mut tail = bytes.as_mut_slice();
        if layout.flags & desc::DYNAMIC_LTREE != 0 {
            tail = encode::put(tail, PROBE);
        }
        let mut stmts = Statements::new(I::Groups::ENTRIES);
        let mut at = 0;
        while let Some((_, (query, lengths))) = stmts.next() {
            let lengths = match *lengths {
                Ok(value) => value,
                Err(error) => return Err(error),
            };
            tail = write_statement(tail, query.name, query.sql, query.param_oids, lengths);
            replies[at] = Reply {
                param_oids: query.param_oids,
                result: query.result,
            };
            at += 1;
        }
        tail.copy_from_slice(encode::SYNC);
        Ok((bytes, replies))
    }

    /// Encodes one static query set; invalid metadata fails compilation.
    pub const fn fixed<const B: usize, const N: usize>() -> Self {
        let parts = &const {
            match Self::try_build::<B, N>() {
                Ok(parts) => parts,
                Err(_) => panic!("prepare"),
            }
        };
        Self {
            wire: &parts.0,
            replies: &parts.1,
            set: PhantomData,
        }
    }

    pub const fn wire(&self) -> &'a [u8] {
        self.wire
    }
}

const fn write_statement<'a>(
    out: &'a mut [u8],
    name: &str,
    sql: &str,
    oids: &[u32],
    (parse, describe): FrameLengths,
) -> &'a mut [u8] {
    use encode::put;

    let mut out = put(encode::parse(out, name, sql, oids, parse), b"D");
    out = put(out, &describe.to_be_bytes());
    out = put(out, b"S");
    out = put(out, name.as_bytes());
    put(out, &[0])
}

pub(crate) struct Cursor<I> {
    index: u32,
    registry: desc::Registry,
    catalog: PhantomData<fn(I) -> I>,
}

impl<I: schema::QuerySet> Cursor<I> {
    pub(crate) fn first() -> Option<Self> {
        (Prepare::<I>::LAYOUT.queries != 0).then_some(Self {
            index: 0,
            registry: desc::Registry::default(),
            catalog: PhantomData,
        })
    }

    fn query_types(&self) -> Option<desc::Registry> {
        if Prepare::<I>::LAYOUT.flags & desc::DYNAMIC_LTREE == 0 {
            return Some(desc::Registry::default());
        }
        self.registry.ltree.and(Some(self.registry))
    }

    pub(crate) fn parameters(&self, payload: &[u8]) -> Result<(), crate::Error> {
        let expected = match I::PREPARE.replies.get(self.index as usize) {
            Some(reply) if self.query_types().is_some() => reply.param_oids,
            _ => &[],
        };
        desc::Types::parameters(payload, expected)
    }

    pub(crate) fn advance(&mut self, payload: &[u8], has_rows: bool) -> Result<bool, crate::Error> {
        let Some(registry) = self.query_types() else {
            if !has_rows {
                return Err(crate::Error::Protocol(Reason::LtreeMissing));
            }
            self.registry.ltree = Some(desc::Types::ltree_oid(payload)?);
            return Ok(true);
        };
        let index = if Prepare::<I>::QUERIES == 1 {
            0
        } else {
            self.index
        };
        if has_rows {
            I::Groups::validate(index, payload, registry)?;
        } else if !payload.is_empty()
            || I::PREPARE
                .replies
                .get(self.index as usize)
                .is_some_and(|reply| matches!(reply.result, result::Kind::Rows))
        {
            return Err(crate::Error::Protocol(Reason::NoDataMismatch));
        }
        let next = index + 1;
        if next == Prepare::<I>::LAYOUT.queries {
            return Ok(false);
        }
        self.index = next;
        Ok(true)
    }
}

const _: () = assert!(size_of::<Cursor<()>>() == 2 * size_of::<u32>());
