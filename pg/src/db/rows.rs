use crate::row::{self, Part as _};
use o3::data::bytes::write;
use std::marker;

pub struct Row<'l, T: row::Read>(pub T::View<'l>);

impl<T: row::Read> Copy for Row<'_, T> {}
impl<T: row::Read> Clone for Row<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

pub struct Rows<'l, T> {
    bytes: &'l [u8],
    count: usize,
    item: marker::PhantomData<T>,
}

impl<T> Default for Rows<'_, T> {
    fn default() -> Self {
        Self::new(0, &[])
    }
}

impl<T> Copy for Rows<'_, T> {}
impl<T> Clone for Rows<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'s, 'l, T: row::Read> write::Record for &'s Row<'l, T>
where
    &'s T::View<'l>: write::Record,
{
    type Shape = <&'s T::View<'l> as write::Record>::Shape;
    type Fields = <&'s T::View<'l> as write::Record>::Fields;
    fn fields(self) -> Self::Fields {
        write::Record::fields(&self.0)
    }
}

impl<'l, T> Rows<'l, T> {
    pub(crate) const fn new(count: usize, bytes: &'l [u8]) -> Self {
        Self {
            bytes,
            count,
            item: marker::PhantomData,
        }
    }
}

impl<T: row::Read> Rows<'_, T> {
    #[cold]
    fn fault(mut self) -> crate::Error {
        const SHORT: crate::Error = crate::Error::Broken("short DataRow");
        self.find_map(Result::err).unwrap_or(SHORT)
    }

    #[doc(hidden)]
    pub const fn is_same<B: row::Read>() -> bool {
        const { row::Leaf::is_same(&T::Parts::COLUMNS, &B::Parts::COLUMNS) }
    }
}

#[inline(always)]
fn open(bytes: &[u8], least: usize) -> Option<(row::Fields<'_>, usize)> {
    let ([_, size @ .., _, _], rest) = bytes.split_first_chunk::<7>()?;
    if rest.len() < least {
        return None;
    }
    let size = 1 + u32::from_be_bytes(*size) as usize;
    Some((row::Fields(rest), bytes.len().wrapping_sub(size)))
}

impl<'l, T: row::Read> Row<'l, T> {
    /// the one row of `bytes`
    pub(crate) fn one(bytes: &'l [u8]) -> Result<T::View<'l>, crate::Error> {
        match Self::read(bytes) {
            Some((row, _)) => Ok(row),
            None => Err(Self::fault(bytes).0),
        }
    }

    /// the first row, and what follows it
    #[inline(always)]
    fn read(bytes: &'l [u8]) -> Option<(T::View<'l>, &'l [u8])> {
        let (fields, left) = open(bytes, const { T::Parts::LEAST })?;
        let (parts, rest) = T::Parts::read::<true>(fields, (), 0).ok()?;
        if rest.0.len() != left {
            return None;
        }
        Some((T::view(parts), rest.0))
    }

    /// what is wrong with the first row, and what follows it
    #[cold]
    fn fault(bytes: &'l [u8]) -> (crate::Error, &'l [u8]) {
        const SHORT: crate::Error = crate::Error::Broken("short DataRow");
        let Some(([_, a, b, c, d, count @ ..], rest)) = bytes.split_first_chunk::<7>() else {
            return (SHORT, &[]);
        };
        let size = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
        let Some((data, tail)) = rest.split_at_checked(size.wrapping_sub(6)) else {
            return (SHORT, &[]);
        };
        use crate::value::Cause;
        let count = u16::from_be_bytes(*count);
        let width = const { T::Parts::COLUMNS.count() };
        let fields = row::Fields(data);
        let whole = fields.count(0);
        let (column, cause) = if usize::from(count) != width {
            let least = width.min(count.into());
            (least + 1, Cause::Columns(count))
        } else if whole < width {
            (whole + 1, Cause::Short)
        } else if let Err((left, cause)) = T::Parts::read::<false>(fields, (), 0) {
            (fields.count(left), cause)
        } else {
            (width + 1, Cause::Left)
        };
        (crate::Error::Value { column, cause }, tail)
    }
}

impl<'l, T: row::Read> Iterator for Rows<'l, T> {
    type Item = Result<T::View<'l>, crate::Error>;
    fn next(&mut self) -> Option<Self::Item> {
        self.count = self.count.checked_sub(1)?;
        let Some((row, rest)) = Row::<T>::read(self.bytes) else {
            let (error, rest) = Row::<T>::fault(self.bytes);
            self.bytes = rest;
            return Some(Err(error));
        };
        self.bytes = rest;
        Some(Ok(row))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.count, Some(self.count))
    }
}

impl<T: row::Read> ExactSizeIterator for Rows<'_, T> {}

pub struct Walk<'l, T> {
    whole: Rows<'l, T>,
    left: &'l [u8],
    jury: write::Jury,
}

impl<'l, T: row::Read> write::Records for Rows<'l, T> {
    type Row<'r> = <T::Lent as row::Part<write::Jury>>::View<'r>;
    type Error = crate::Error;
    type Walk<'a>
        = Walk<'l, T>
    where
        Self: 'a;

    fn walk(&self) -> Walk<'l, T> {
        const {
            let lent = <T::Lent as row::Part<write::Jury>>::COLUMNS;
            assert!(row::Leaf::is_same(&T::Parts::COLUMNS, &lent));
        }
        Walk {
            whole: *self,
            left: self.bytes,
            jury: write::Jury::new(),
        }
    }

    fn least(&self) -> usize {
        self.count
    }

    #[inline(always)]
    fn next<'r>(walk: &'r mut Walk<'l, T>) -> Option<Result<Self::Row<'r>, crate::Error>> {
        let Walk { whole, left, jury } = walk;
        if left.is_empty() && jury.is_sure() {
            return None;
        }
        if let Some((fields, end)) = open(left, const { T::Lent::LEAST })
            && let Ok((row, rest)) = T::Lent::read::<true>(fields, jury, 0)
            && rest.0.len() == end
        {
            *left = rest.0;
            return Some(Ok(row));
        }
        Some(Err(whole.fault()))
    }
}
