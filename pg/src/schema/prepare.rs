use std::marker::PhantomData;

use crate::{
    protocol::{Reason, encode},
    schema::{
        self, desc,
        groups::{LTREE_PROBE_SQL, Layout, Lengths, List, Statements, statement_lengths},
        result,
    },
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

struct Wire<'a, const B: usize, const N: usize> {
    bytes: [u8; B],
    replies: [Reply<'a>; N],
}

impl<'a, const B: usize, const N: usize> Wire<'a, B, N> {
    const fn build(mut stmts: Statements<'a>, layout: Layout) -> Result<Self, encode::Error> {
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
        let mut wire = Self {
            bytes: [0; B],
            replies: [Reply {
                param_oids: &[],
                result: result::Kind::Command,
            }; N],
        };
        let mut tail = wire.bytes.as_mut_slice();
        if layout.flags & desc::DYNAMIC_LTREE != 0 {
            let lengths = match statement_lengths(schema::LTREE_PROBE_NAME, LTREE_PROBE_SQL, &[]) {
                Ok(value) => value,
                Err(error) => return Err(error),
            };
            tail = write_statement(
                tail,
                schema::LTREE_PROBE_NAME,
                LTREE_PROBE_SQL,
                &[],
                lengths,
            );
        }
        let mut at = 0;
        while let Some((_, query)) = stmts.next() {
            let lengths = match statement_lengths(query.name, query.sql, query.param_oids) {
                Ok(value) => value,
                Err(error) => return Err(error),
            };
            tail = write_statement(tail, query.name, query.sql, query.param_oids, lengths);
            wire.replies[at] = Reply {
                param_oids: query.param_oids,
                result: query.result,
            };
            at += 1;
        }
        tail.copy_from_slice(encode::SYNC);
        Ok(wire)
    }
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

    /// Encodes one static query set; invalid metadata fails compilation.
    pub const fn fixed<const B: usize, const N: usize>() -> Self {
        let wire = &const {
            match Wire::<B, N>::build(Statements::new(I::Groups::ENTRIES), Self::LAYOUT) {
                Ok(wire) => wire,
                Err(_) => panic!("prepare"),
            }
        };
        Self {
            wire: &wire.bytes,
            replies: &wire.replies,
            set: PhantomData,
        }
    }

    pub const fn wire(&self) -> &'a [u8] {
        self.wire
    }
}

const fn write_statement<'a>(
    mut out: &'a mut [u8],
    name: &str,
    sql: &str,
    mut oids: &[u32],
    lengths: Lengths,
) -> &'a mut [u8] {
    use encode::put;

    out = put(out, b"P");
    out = put(out, &lengths.parse.to_be_bytes());
    out = put(out, name.as_bytes());
    out = put(out, &[0]);
    out = put(out, sql.as_bytes());
    out = put(out, &[0]);
    out = put(out, &(oids.len() as i16).to_be_bytes());
    while let Some((&oid, rest)) = oids.split_first() {
        out = put(out, &oid.to_be_bytes());
        oids = rest;
    }
    out = put(out, b"D");
    out = put(out, &lengths.describe.to_be_bytes());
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

    fn metadata(&self) -> &Reply<'_> {
        // SAFETY: first and advance admit only positions in this immutable catalog.
        unsafe { I::PREPARE.replies.get_unchecked(self.index as usize) }
    }

    fn query_types(&self) -> Option<desc::Registry> {
        if Prepare::<I>::LAYOUT.flags & desc::DYNAMIC_LTREE == 0 {
            return Some(desc::Registry::default());
        }
        self.registry.ltree.map(|_| self.registry)
    }

    pub(crate) fn parameters(&self, payload: &[u8]) -> Result<(), crate::Error> {
        let expected = if self.query_types().is_some() {
            self.metadata().param_oids
        } else {
            &[]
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
        if has_rows {
            I::Groups::validate(self.index, payload, registry)?;
        } else if matches!(self.metadata().result, result::Kind::Rows) || !payload.is_empty() {
            return Err(crate::Error::Protocol(Reason::NoDataMismatch));
        }
        let next = self.index + 1;
        if next == Prepare::<I>::LAYOUT.queries {
            return Ok(false);
        }
        self.index = next;
        Ok(true)
    }
}

const _: () = assert!(size_of::<Cursor<()>>() == 2 * size_of::<u32>());
