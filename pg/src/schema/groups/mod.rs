use crate::schema::{self, desc};

mod proof;
use proof::Proof;

pub use super::prepare::try_size;

impl Proof for () {}
impl<Head, Tail> Proof for (Head, Tail) {}

#[doc(hidden)]
pub struct Entry<T: 'static> {
    pub(super) head: T,
    pub(super) tail: Entries<T>,
}

pub(super) type Entries<T> = Option<&'static Entry<T>>;
pub(super) type Queries = Entries<schema::QueryMeta<'static>>;

#[doc(hidden)]
pub trait Items: Proof {
    const COUNT: usize;
    const ENTRIES: Queries;

    fn validate(query: u32, payload: &[u8], registry: desc::Registry) -> Result<(), crate::Error>;
}

#[doc(hidden)]
pub trait List<P = ()>: Proof<P> {
    const COUNT: usize;
    const QUERIES: usize;
    const ENTRIES: Entries<(usize, Queries)>;

    fn validate(query: u32, payload: &[u8], registry: desc::Registry) -> Result<(), crate::Error>;
}

impl Items for () {
    const COUNT: usize = 0;
    const ENTRIES: Queries = None;

    fn validate(_: u32, _: &[u8], _: desc::Registry) -> Result<(), crate::Error> {
        Err(crate::Error::QueryMetadata)
    }
}

impl<P> List<P> for ()
where
    (): Proof<P>,
{
    const COUNT: usize = 0;
    const QUERIES: usize = 0;
    const ENTRIES: Entries<(usize, Queries)> = None;

    fn validate(_: u32, _: &[u8], _: desc::Registry) -> Result<(), crate::Error> {
        Err(crate::Error::QueryMetadata)
    }
}

impl<Head: schema::TypedQuery, Tail: Items> Items for (Head, Tail) {
    const COUNT: usize = 1 + Tail::COUNT;
    const ENTRIES: Queries = Some(&Entry {
        head: Head::BIND.metadata(),
        tail: Tail::ENTRIES,
    });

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
    (Head, Tail): Proof<P>,
{
    const COUNT: usize = 1 + Tail::COUNT;
    const QUERIES: usize = Head::Items::COUNT + Tail::QUERIES;
    const ENTRIES: Entries<(usize, Queries)> = Some(&Entry {
        head: (Head::Items::COUNT, Head::Items::ENTRIES),
        tail: Tail::ENTRIES,
    });

    fn validate(query: u32, payload: &[u8], registry: desc::Registry) -> Result<(), crate::Error> {
        if (query as usize) < Head::Items::COUNT {
            Head::Items::validate(query, payload, registry)
        } else {
            Tail::validate(query - Head::Items::COUNT as u32, payload, registry)
        }
    }
}
