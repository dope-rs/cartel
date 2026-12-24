use crate::{
    conn::sealed::line,
    row::{self, shape},
    sql,
};

#[diagnostic::on_unimplemented(
    message = "the rows of this answer are lent and do not outlive the call",
    note = "declare T, Option<T> or Vec<T>, or run it on a Database"
)]
pub trait Owned {
    const COUNT: bool = false;
    const NONE: Self::Held;
    type Row: shape::Shape;
    type Own;
    type Held;
    fn row(held: &mut Self::Held, line: line::Line<'_>) -> Result<(), crate::Error>;
    fn end(held: Self::Held, changed: u64) -> Result<Self::Own, crate::Error>;
}

impl<T: row::Read> Owned for sql::Own<sql::All<T>> {
    const NONE: Self::Held = Vec::new();
    type Row = T;
    type Own = Vec<T::Own>;
    type Held = Self::Own;
    fn row(held: &mut Self::Held, line: line::Line<'_>) -> Result<(), crate::Error> {
        held.push(T::own(line.view::<T>()?)?);
        Ok(())
    }
    fn end(held: Self::Held, _: u64) -> Result<Self::Own, crate::Error> {
        Ok(held)
    }
}

impl<T: row::Read> Owned for sql::Own<sql::One<T>> {
    const NONE: Self::Held = None;
    type Row = T;
    type Own = T::Own;
    type Held = Option<T::Own>;
    fn row(held: &mut Self::Held, line: line::Line<'_>) -> Result<(), crate::Error> {
        if held.is_some() {
            return Err(crate::Error::Many);
        }
        *held = Some(T::own(line.view::<T>()?)?);
        Ok(())
    }
    fn end(held: Self::Held, _: u64) -> Result<Self::Own, crate::Error> {
        match held {
            Some(row) => Ok(row),
            None => Err(crate::Error::Missing),
        }
    }
}

impl<T: row::Read> Owned for sql::Own<sql::First<T>> {
    const NONE: Self::Held = None;
    type Row = T;
    type Own = Option<T::Own>;
    type Held = Self::Own;
    fn row(held: &mut Self::Held, line: line::Line<'_>) -> Result<(), crate::Error> {
        sql::Own::<sql::One<T>>::row(held, line)
    }
    fn end(held: Self::Held, _: u64) -> Result<Self::Own, crate::Error> {
        Ok(held)
    }
}

impl Owned for sql::Count {
    const COUNT: bool = true;
    const NONE: Self::Held = ();
    type Row = ();
    type Own = u64;
    type Held = ();
    fn row((): &mut (), _: line::Line<'_>) -> Result<(), crate::Error> {
        Err(crate::Error::Many)
    }
    fn end((): (), changed: u64) -> Result<u64, crate::Error> {
        Ok(changed)
    }
}

impl<const COUNT: bool> Owned for sql::Done<COUNT> {
    const COUNT: bool = COUNT;
    const NONE: Self::Held = ();
    type Row = ();
    type Own = ();
    type Held = ();
    fn row((): &mut (), _: line::Line<'_>) -> Result<(), crate::Error> {
        Err(crate::Error::Many)
    }
    fn end((): (), changed: u64) -> Result<(), crate::Error> {
        if COUNT && changed == 0 {
            return Err(crate::Error::Missing);
        }
        Ok(())
    }
}
