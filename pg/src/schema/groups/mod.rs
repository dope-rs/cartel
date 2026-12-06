use crate::protocol::encode;
use crate::schema::{self, desc};

mod member;
pub(crate) use member::Member;
use std::mem;

#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct Entries<'a, T> {
    len: usize,
    head: Option<&'a (T, Self)>,
}

impl<'a, T: Copy> Entries<'a, T> {
    const EMPTY: Self = Self { len: 0, head: None };

    const fn prepend(link: &'a (T, Self)) -> Self {
        Self {
            len: link.1.len + 1,
            head: Some(link),
        }
    }

    const fn next(&mut self) -> Option<T> {
        let Some(&(item, tail)) = self.head else {
            return None;
        };
        *self = tail;
        Some(item)
    }
}

type Queries<'a> = Entries<'a, schema::QueryMeta<'a>>;
type Catalog<'a> = Entries<'a, Queries<'a>>;

#[doc(hidden)]
pub trait Items: Member {
    const ENTRIES: Queries<'static>;
    fn validate(query: u32, payload: &[u8], registry: desc::Registry) -> Result<(), crate::Error>;
}

#[doc(hidden)]
pub trait List<P = ()>: Member<P> {
    const ENTRIES: Catalog<'static>;
    const LAYOUT: Result<Layout, encode::Error> = Layout::new(Statements::new(Self::ENTRIES));
    fn validate(query: u32, payload: &[u8], registry: desc::Registry) -> Result<(), crate::Error>;
}

impl Items for () {
    const ENTRIES: Queries<'_> = Entries::EMPTY;

    fn validate(_: u32, _: &[u8], _: desc::Registry) -> Result<(), crate::Error> {
        Err(crate::Error::QueryMetadata)
    }
}

impl List for () {
    const ENTRIES: Catalog<'_> = Entries::EMPTY;

    fn validate(_: u32, _: &[u8], _: desc::Registry) -> Result<(), crate::Error> {
        Err(crate::Error::QueryMetadata)
    }
}

impl<Head: schema::TypedQuery, Tail: Items> Items for (Head, Tail) {
    const ENTRIES: Queries<'_> = Entries::prepend(&(Head::BIND.metadata(), Tail::ENTRIES));

    fn validate(query: u32, payload: &[u8], registry: desc::Registry) -> Result<(), crate::Error> {
        if query == 0 {
            desc::Types::query::<Head>(payload, registry)
        } else {
            Tail::validate(query - 1, payload, registry)
        }
    }
}

impl<Head: schema::QueryGroup, Tail: List, P> List<P> for (Head, Tail)
where
    (Head, Tail): Member<P>,
{
    const ENTRIES: Catalog<'_> = Entries::prepend(&(Head::Items::ENTRIES, Tail::ENTRIES));

    fn validate(query: u32, payload: &[u8], registry: desc::Registry) -> Result<(), crate::Error> {
        let count = Head::Items::ENTRIES.len;
        if (query as usize) < count {
            Head::Items::validate(query, payload, registry)
        } else {
            Tail::validate(query - count as u32, payload, registry)
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Statements<'a> {
    groups: Catalog<'a>,
    items: Queries<'a>,
    group: u32,
    query: u32,
}

impl<'a> Statements<'a> {
    pub(super) const fn new(groups: Catalog<'a>) -> Self {
        Self {
            groups,
            items: Entries::EMPTY,
            group: 0,
            query: 0,
        }
    }

    pub(super) const fn count(mut self) -> Result<u32, encode::Error> {
        if self.groups.len > u32::MAX as usize {
            return Err(encode::Error::GroupCount {
                actual: self.groups.len,
            });
        }
        let mut count = 0;
        while let Some(group) = self.groups.next() {
            if group.len > (u32::MAX - count) as usize {
                return Err(encode::Error::StatementCount {
                    current: count,
                    additional: group.len,
                });
            }
            count += group.len as u32;
        }
        Ok(count)
    }

    pub(super) const fn next(&mut self) -> Option<(encode::Position, schema::QueryMeta<'a>)> {
        loop {
            if let Some(item) = self.items.next() {
                let at = encode::Position {
                    group: self.group - 1,
                    query: self.query,
                };
                self.query += 1;
                return Some((at, item));
            }
            let Some(items) = self.groups.next() else {
                return None;
            };
            self.group += 1;
            self.query = 0;
            self.items = items;
        }
    }
}

pub(super) const LTREE_PROBE_SQL: &str = "SELECT NULL::ltree";

#[doc(hidden)]
pub struct Layout {
    pub(super) bytes: usize,
    pub(super) queries: u32,
    pub(super) flags: u8,
}

impl Layout {
    pub(super) const fn new(mut stmts: Statements<'_>) -> Result<Self, encode::Error> {
        let total = match stmts.count() {
            Ok(total) => total,
            Err(error) => return Err(error),
        };
        let mut flags = 0;
        let mut names = stmts;
        while let Some((first, query)) = names.next() {
            let mut rest = names;
            while let Some((second, other)) = rest.next() {
                if schema::is_same_name(query.name, other.name) {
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
        while let Some((_, query)) = stmts.next() {
            let lengths = match statement_lengths(query.name, query.sql, query.param_oids) {
                Ok(value) => value,
                Err(error) => return Err(error),
            };
            bytes = match add(encode::Scope::Preparation, bytes, lengths.wire) {
                Ok(value) => value,
                Err(error) => return Err(error),
            };
        }
        Ok(Self {
            bytes,
            queries: total,
            flags,
        })
    }
}

pub(super) struct Lengths {
    pub(super) parse: i32,
    pub(super) describe: i32,
    wire: usize,
}

pub(super) const fn add(
    scope: encode::Scope,
    current: usize,
    added: usize,
) -> Result<usize, encode::Error> {
    match current.checked_add(added) {
        Some(total) => Ok(total),
        None => Err(encode::Error::LengthOverflow {
            scope,
            current,
            additional: added,
        }),
    }
}

/// Each string terminator fits usize. Parse field additions retain wire order.
/// The admitted Parse length bounds the shorter Describe frame.
pub(super) const fn statement_lengths(
    name: &str,
    sql: &str,
    oids: &[u32],
) -> Result<Lengths, encode::Error> {
    let fields = [name.len() + 1, sql.len() + 1, 2, mem::size_of_val(oids)];
    let mut rest = fields.as_slice();
    let mut parse = 4;
    while let Some((&field, tail)) = rest.split_first() {
        parse = match add(encode::Scope::Frame, parse, field) {
            Ok(total) => total,
            Err(error) => return Err(error),
        };
        rest = tail;
    }
    let length = match encode::wire_length(parse) {
        Ok(length) => length,
        Err(error) => return Err(error),
    };
    let describe = name.len() + 6;
    Ok(Lengths {
        parse: length,
        describe: describe as i32,
        wire: parse + describe + 2,
    })
}
