use std::marker::PhantomData;

use crate::{
    protocol::Reason,
    schema::{self, desc, groups::List, result},
};

pub(crate) struct Cursor<I> {
    index: u32,
    registry: desc::Registry,
    catalog: PhantomData<fn(I) -> I>,
}

impl<I: schema::QuerySet> Cursor<I> {
    pub(crate) fn first() -> Option<Self> {
        (!I::PREPARE.replies.is_empty()).then_some(Self {
            index: 0,
            registry: desc::Registry::default(),
            catalog: PhantomData,
        })
    }

    fn metadata(&self) -> &'static super::Reply {
        // SAFETY: first and advance admit only positions in this immutable catalog.
        unsafe { I::PREPARE.replies.get_unchecked(self.index as usize) }
    }

    fn query_types(&self) -> Option<desc::Registry> {
        if I::PREPARE.flags & desc::DYNAMIC_LTREE == 0 {
            return Some(desc::Registry::default());
        }
        // The probe precedes query zero and supplies this connection's OID.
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

    #[inline(always)]
    pub(crate) fn advance(
        &mut self,
        payload: &[u8],
        has_row_description: bool,
    ) -> Result<bool, crate::Error> {
        let Some(registry) = self.query_types() else {
            if !has_row_description {
                return Err(crate::Error::Protocol(Reason::LtreeMissing));
            }
            self.registry.ltree = Some(desc::Types::ltree_oid(payload)?);
            return Ok(true);
        };
        if has_row_description {
            I::Groups::validate(self.index, payload, registry)?;
        } else if matches!(self.metadata().result, result::Kind::Rows) || !payload.is_empty() {
            return Err(crate::Error::Protocol(Reason::NoDataMismatch));
        }
        let next = self.index + 1;
        if next as usize == I::PREPARE.replies.len() {
            return Ok(false);
        }
        self.index = next;
        Ok(true)
    }
}

const _: () = assert!(size_of::<Cursor<()>>() == 2 * size_of::<u32>());
