use std::marker::PhantomData;

pub(super) mod catalog;
mod frames;
use frames::{add, statement_lengths, write_statement};

use crate::{
    protocol::encode,
    schema::{
        self, desc,
        groups::{Entries, List, Queries},
        result,
    },
};

#[derive(Clone, Copy)]
pub(crate) struct Reply {
    pub(crate) param_oids: &'static [u32],
    pub(crate) result: result::Kind,
}

/// Exact, compile-time PostgreSQL preparation workload for one query set.
pub struct Prepare<I> {
    wire: &'static [u8],
    replies: &'static [Reply],
    flags: u8,
    set: PhantomData<fn(I) -> I>,
}

const LTREE_PROBE_SQL: &str = "SELECT NULL::ltree";

#[derive(Clone, Copy)]
struct Statements {
    groups: Entries<(usize, Queries)>,
    items: Queries,
    group: u32,
    query: u32,
}

impl Statements {
    const fn new<L: List>() -> Self {
        Self {
            groups: L::ENTRIES,
            items: None,
            group: 0,
            query: 0,
        }
    }

    const fn next(&mut self) -> Option<(encode::Position, schema::QueryMeta<'static>)> {
        loop {
            if let Some(entry) = self.items {
                let position = encode::Position {
                    group: self.group - 1,
                    query: self.query,
                };
                self.query += 1;
                self.items = entry.tail;
                return Some((position, entry.head));
            }
            let Some(group) = self.groups else {
                return None;
            };
            self.groups = group.tail;
            self.group += 1;
            self.query = 0;
            self.items = group.head.1;
        }
    }
}

struct Layout {
    bytes: usize,
    flags: u8,
}

impl Layout {
    const fn new<L: List>() -> Result<Self, encode::Error> {
        if L::COUNT > u32::MAX as usize {
            return Err(encode::Error::GroupCount { actual: L::COUNT });
        }
        let mut total = 0u32;
        let mut groups = L::ENTRIES;
        while let Some(group) = groups {
            let len = group.head.0;
            if len > (u32::MAX - total) as usize {
                return Err(encode::Error::StatementCount {
                    current: total,
                    additional: len,
                });
            }
            total += len as u32;
            groups = group.tail;
        }
        let mut flags = 0;
        let mut declarations = Statements::new::<L>();
        while let Some((first, query)) = declarations.next() {
            let mut rest = declarations;
            while let Some((second, other)) = rest.next() {
                if cartel_core::sql::eq(query.name, other.name) {
                    return Err(encode::Error::DuplicateStatement { first, second });
                }
            }
            flags |= query.dynamic_types;
        }

        let mut bytes = encode::SYNC.len();
        if flags & desc::DYNAMIC_LTREE != 0 {
            if total == u32::MAX {
                return Err(encode::Error::StatementCount {
                    current: total,
                    additional: 1,
                });
            }
            let probe = match statement_lengths(schema::LTREE_PROBE_NAME, LTREE_PROBE_SQL, &[]) {
                Ok(value) => value,
                Err(error) => return Err(error),
            };
            bytes = match add(encode::Scope::Preparation, bytes, probe.wire) {
                Ok(value) => value,
                Err(error) => return Err(error),
            };
        }
        let mut declarations = Statements::new::<L>();
        while let Some((_, query)) = declarations.next() {
            let lengths = match statement_lengths(query.name, query.sql, query.param_oids) {
                Ok(value) => value,
                Err(error) => return Err(error),
            };
            bytes = match add(encode::Scope::Preparation, bytes, lengths.wire) {
                Ok(value) => value,
                Err(error) => return Err(error),
            };
        }
        Ok(Self { bytes, flags })
    }
}

pub const fn try_size<L: List>() -> Result<usize, encode::Error> {
    match Layout::new::<L>() {
        Ok(layout) => Ok(layout.bytes),
        Err(error) => Err(error),
    }
}

struct Wire<const B: usize, const N: usize> {
    bytes: [u8; B],
    replies: [Reply; N],
    flags: u8,
}

impl<const B: usize, const N: usize> Wire<B, N> {
    const fn build<I: schema::QuerySet>() -> Result<Self, encode::Error> {
        let layout = match Prepare::<I>::LAYOUT {
            Ok(value) => value,
            Err(error) => return Err(error),
        };
        if B != layout.bytes {
            return Err(encode::Error::PreparationSize {
                expected: layout.bytes,
                actual: B,
            });
        }
        if N != I::Groups::QUERIES {
            return Err(encode::Error::PreparationSize {
                expected: I::Groups::QUERIES,
                actual: N,
            });
        }
        let mut wire = Self {
            bytes: [0; B],
            replies: [Reply {
                param_oids: &[],
                result: result::Kind::Command,
            }; N],
            flags: layout.flags,
        };
        let mut tail = wire.bytes.as_mut_slice();
        if layout.flags & desc::DYNAMIC_LTREE != 0 {
            let lengths = match statement_lengths(schema::LTREE_PROBE_NAME, LTREE_PROBE_SQL, &[]) {
                Ok(value) => value,
                Err(error) => return Err(error),
            };
            write_statement(
                &mut tail,
                schema::LTREE_PROBE_NAME,
                LTREE_PROBE_SQL,
                &[],
                lengths,
            );
        }
        let mut declarations = Statements::new::<I::Groups>();
        let mut at = 0;
        while let Some((_, query)) = declarations.next() {
            let lengths = match statement_lengths(query.name, query.sql, query.param_oids) {
                Ok(value) => value,
                Err(error) => return Err(error),
            };
            write_statement(&mut tail, query.name, query.sql, query.param_oids, lengths);
            wire.replies[at] = Reply {
                param_oids: query.param_oids,
                result: query.result,
            };
            at += 1;
        }
        encode::put(&mut tail, encode::SYNC);
        Ok(wire)
    }
}

impl<I: schema::QuerySet> Prepare<I> {
    const LAYOUT: Result<Layout, encode::Error> = Layout::new::<I::Groups>();
    pub const QUERIES: usize = I::Groups::QUERIES;

    /// Computes the static wire bound; overflow fails compilation.
    pub const fn size() -> usize {
        const {
            match Self::LAYOUT {
                Ok(layout) => layout,
                Err(_) => panic!("prepare"),
            }
        }
        .bytes
    }

    /// Encodes one static query set; invalid metadata fails compilation.
    pub const fn fixed<const B: usize, const N: usize>() -> Self {
        let wire = &const {
            match Wire::<B, N>::build::<I>() {
                Ok(wire) => wire,
                Err(_) => panic!("prepare"),
            }
        };
        Self {
            wire: &wire.bytes,
            replies: &wire.replies,
            flags: wire.flags,
            set: PhantomData,
        }
    }

    pub const fn wire(&self) -> &'static [u8] {
        self.wire
    }

    pub const fn statements(&self) -> u32 {
        self.replies.len() as u32 + (self.flags & desc::DYNAMIC_LTREE != 0) as u32
    }
}
