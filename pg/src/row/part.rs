use crate::{
    row::{self, leaf},
    value,
};

pub trait Part<E: row::Ear = ()> {
    type View<'l>;
    const COLUMNS: leaf::Column;
    const LEAST: usize;
    fn read<'r, 'l: 'r, const SURE: bool>(
        fields: row::Fields<'l>,
        ear: E::At<'r>,
        after: usize,
    ) -> Result<(Self::View<'r>, row::Fields<'l>), (usize, value::Cause)>;
}

impl<T: value::Value, E: row::Ear> Part<E> for T {
    type View<'l> = T::View<'l>;
    const COLUMNS: leaf::Column = leaf::Column::Value {
        leaf: <T as row::Cell>::LEAF,
        null: <T as row::Cell>::NULL,
    };
    const LEAST: usize = match T::SIZE {
        Some(size) => 4 + size,
        None => 4,
    };
    #[inline(always)]
    fn read<'r, 'l: 'r, const SURE: bool>(
        fields: row::Fields<'l>,
        _: E::At<'r>,
        after: usize,
    ) -> Result<(Self::View<'r>, row::Fields<'l>), (usize, value::Cause)> {
        let found = match T::SIZE {
            Some(size) => fields.fixed(size),
            None => fields.sized(after),
        };
        if SURE {
            if let Some((field, rest)) = found
                && let Ok(view) = T::read(field)
            {
                return Ok((view, rest));
            }
            return Err((0, value::Cause::Short));
        }
        let (field, rest) = found.ok_or_else(|| fields.fault())?;
        match T::read(field) {
            Ok(view) => Ok((view, rest)),
            Err(cause) => Err((rest.0.len(), cause)),
        }
    }
}

impl<P: Part<E>, E: row::Ear> Part<E> for Option<P> {
    type View<'l> = Option<P::View<'l>>;
    const COLUMNS: leaf::Column = P::COLUMNS.optional();
    const LEAST: usize = 4 * P::COLUMNS.count();
    #[inline(always)]
    fn read<'r, 'l: 'r, const SURE: bool>(
        fields: row::Fields<'l>,
        ear: E::At<'r>,
        after: usize,
    ) -> Result<(Self::View<'r>, row::Fields<'l>), (usize, value::Cause)> {
        if let Some((head, rest)) = fields.0.split_at_checked(Self::LEAST)
            && head.as_chunks::<4>().0.iter().all(|size| *size == [255; 4])
        {
            return Ok((None, row::Fields(rest)));
        }
        let (view, rest) = P::read::<SURE>(fields, ear, after)?;
        if rest.0.len() < after {
            return Err((rest.0.len(), value::Cause::Short));
        }
        Ok((Some(view), rest))
    }
}
