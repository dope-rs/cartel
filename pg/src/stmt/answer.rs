use crate::{row, stmt};
use cartel_core::sql;

/// how many rows a query may give, and what they are
pub trait Answer: stmt::Seal {
    type Mode;
    const ONE: bool = false;
    const LEAST: bool = false;
    const COLUMNS: sql::Column<row::Leaf>;
    type View<'l>;
    type Own;
    fn view<'l>(count: u64, rows: &'l [u8]) -> Result<Self::View<'l>, crate::Error>;
    fn own(view: Self::View<'_>) -> Result<Self::Own, crate::Error>;
}

impl<T: row::Read> Answer for sql::All<T> {
    type Mode = ();
    const COLUMNS: sql::Column<row::Leaf> = <T::Parts as row::Part>::COLUMNS;
    type View<'l> = crate::Rows<'l, T>;
    type Own = Vec<T::Own>;
    fn view(count: u64, rows: &[u8]) -> Result<Self::View<'_>, crate::Error> {
        Ok(crate::Rows::new(count as usize, rows))
    }
    fn own(view: Self::View<'_>) -> Result<Self::Own, crate::Error> {
        let mut items = Vec::with_capacity(view.len());
        for item in view {
            items.push(T::own(item?).map_err(crate::Error::Own)?);
        }
        Ok(items)
    }
}

impl<T: row::Read> Answer for sql::Stream<T> {
    type Mode = Self;
    const COLUMNS: sql::Column<row::Leaf> = <T::Parts as row::Part>::COLUMNS;
    type View<'l> = crate::Rows<'l, T>;
    type Own = Vec<T::Own>;
    fn view(count: u64, rows: &[u8]) -> Result<Self::View<'_>, crate::Error> {
        sql::All::<T>::view(count, rows)
    }
    fn own(view: Self::View<'_>) -> Result<Self::Own, crate::Error> {
        sql::All::<T>::own(view)
    }
}

impl<T: row::Read> Answer for sql::One<T> {
    type Mode = ();
    const ONE: bool = true;
    const LEAST: bool = true;
    const COLUMNS: sql::Column<row::Leaf> = <T::Parts as row::Part>::COLUMNS;
    type View<'l> = crate::Row<'l, T>;
    type Own = T::Own;
    fn view(count: u64, rows: &[u8]) -> Result<Self::View<'_>, crate::Error> {
        match count {
            0 => Err(crate::Error::Missing),
            1 => crate::Row::<T>::one(rows).map(crate::Row),
            _ => Err(crate::Error::Many),
        }
    }
    fn own(view: Self::View<'_>) -> Result<Self::Own, crate::Error> {
        T::own(view.0).map_err(crate::Error::Own)
    }
}

impl<T: row::Read> Answer for sql::First<T> {
    type Mode = ();
    const ONE: bool = true;
    const COLUMNS: sql::Column<row::Leaf> = <T::Parts as row::Part>::COLUMNS;
    type View<'l> = Option<crate::Row<'l, T>>;
    type Own = Option<T::Own>;
    fn view(count: u64, rows: &[u8]) -> Result<Self::View<'_>, crate::Error> {
        match count {
            0 => Ok(None),
            _ => sql::One::<T>::view(count, rows).map(Some),
        }
    }
    fn own(view: Self::View<'_>) -> Result<Self::Own, crate::Error> {
        view.map(sql::One::<T>::own).transpose()
    }
}

impl Answer for sql::Count {
    type Mode = ();
    const COLUMNS: sql::Column<row::Leaf> = sql::Column::NONE;
    type View<'l> = u64;
    type Own = u64;
    fn view(count: u64, _: &[u8]) -> Result<u64, crate::Error> {
        Ok(count)
    }
    fn own(view: u64) -> Result<u64, crate::Error> {
        Ok(view)
    }
}

impl<const COUNT: bool> Answer for sql::Done<COUNT> {
    type Mode = ();
    const LEAST: bool = COUNT;
    const COLUMNS: sql::Column<row::Leaf> = sql::Column::NONE;
    type View<'l> = ();
    type Own = ();
    fn view(count: u64, _: &[u8]) -> Result<(), crate::Error> {
        if COUNT && count == 0 {
            return Err(crate::Error::Missing);
        }
        Ok(())
    }
    fn own((): ()) -> Result<(), crate::Error> {
        Ok(())
    }
}

impl<A: Answer> Answer for sql::Own<A> {
    type Mode = ();
    const ONE: bool = A::ONE;
    const LEAST: bool = A::LEAST;
    const COLUMNS: sql::Column<row::Leaf> = A::COLUMNS;
    type View<'l> = A::Own;
    type Own = A::Own;
    fn view(count: u64, rows: &[u8]) -> Result<A::Own, crate::Error> {
        A::own(A::view(count, rows)?)
    }
    fn own(view: A::Own) -> Result<A::Own, crate::Error> {
        Ok(view)
    }
}
