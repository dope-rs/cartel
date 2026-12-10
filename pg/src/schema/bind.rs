use crate::protocol::encode::{self, bind};
use crate::schema::{QueryMeta, Row, TypedQuery, desc::Validate as _, result};
use std::marker::PhantomData;

/// The fixed bytes of a typed Bind, Execute and Sync.
pub struct Bind<'a, Q: ?Sized> {
    wire: &'a [u8],
    query: PhantomData<fn(&Q) -> &Q>,
}

impl<'a, Q: TypedQuery> Bind<'a, Q> {
    pub(crate) const fn wire<const CLOSE: bool>(&self) -> &'a [u8] {
        if CLOSE {
            self.wire
        } else {
            self.wire.split_at(self.wire.len() - encode::SYNC.len()).0
        }
    }

    pub(crate) const VALUES: usize = 11 + Q::STATEMENT_NAME.len() + 2 * Q::PARAM_FORMAT_CODES.len();

    pub(crate) const fn metadata(&self) -> QueryMeta<'a> {
        QueryMeta {
            name: Q::STATEMENT_NAME,
            sql: Q::SQL,
            param_oids: Q::PARAM_OIDS,
            result: <Q::Result as result::Shape>::KIND,
            dynamic_types: <Q::Row as Row>::Description::DYNAMIC_TYPES,
        }
    }

    pub const fn size() -> usize {
        bind::size(
            Q::STATEMENT_NAME,
            Q::PARAM_FORMAT_CODES,
            Q::RESULT_FORMAT_CODES,
        )
    }

    pub const fn fixed<const N: usize>() -> Self {
        Self {
            wire: &const {
                match match QueryMeta::<'a>::check::<Q>() {
                    Ok(()) => bind::build::<N>(
                        Q::STATEMENT_NAME,
                        Q::PARAM_OIDS.len() as i16,
                        Q::PARAM_FORMAT_CODES,
                        Q::RESULT_FORMAT_CODES,
                    ),
                    Err(error) => Err(error),
                } {
                    Ok(wire) => wire,
                    Err(_) => panic!("bind"),
                }
            },
            query: PhantomData,
        }
    }
}
