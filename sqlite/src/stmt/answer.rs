use crate::{
    db::run::{self, ask, list},
    row::{self, shape},
    sql,
    stmt::owned,
};

/// what a query of a catalog gives: `T`, `Option<T>`, `Vec<T>`, `Rows<T>`, `Stream<T>`, `u64` or nothing
pub trait Answer: Sized {
    type Row: shape::Shape;
    type Mode;
    type Call<'a, P>: From<ask::Ask<'a, P, Self>>;
    const COUNT: bool = false;
}

impl<A: owned::Owned> Answer for A {
    type Row = A::Row;
    type Mode = ();
    type Call<'a, P> = run::Run<'a, P, A>;
    const COUNT: bool = A::COUNT;
}

impl<T: row::Read> Answer for sql::All<T> {
    type Row = T;
    type Mode = ();
    type Call<'a, P> = list::List<'a, P, T>;
}

impl<T: row::Read> Answer for sql::Stream<T> {
    type Row = T;
    type Mode = Self;
    type Call<'a, P> = crate::Stream<'a, P, T>;
}
