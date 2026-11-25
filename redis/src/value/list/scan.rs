use crate::value::{
    self,
    list::{self, bulks},
    reply, source,
};

/// A SCAN cursor and its borrowed key array sharing one retained reply.
pub struct Scan<'s, 'arena, 'region> {
    cursor: u64,
    keys: bulks::Array<'s, 'arena, 'region>,
}

impl source::Sealed for Scan<'_, '_, '_> {}

impl<'s, 'arena, 'region> source::Scan for Scan<'s, 'arena, 'region> {
    type Bulks = bulks::Array<'s, 'arena, 'region>;

    fn cursor(&self) -> u64 {
        self.cursor
    }

    fn keys(&self) -> &Self::Bulks {
        &self.keys
    }
}

impl<'s, 'arena, 'region> Scan<'s, 'arena, 'region> {
    pub(crate) fn try_decode<const ID: u8>(
        reply: value::Reply<'s, 'arena, 'region>,
    ) -> Result<
        Self,
        reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>,
    > {
        let (cursor, keys) = list::Lease::scan(reply)?;
        Ok(Self {
            cursor,
            keys: bulks::Array::try_new(keys)?,
        })
    }
}
