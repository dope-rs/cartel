use crate::{db::run::ask, row, sql, stmt::args};
use std::{pin, task};

#[must_use = "a query runs when it is awaited"]
pub struct List<'a, P, T>(ask::Ask<'a, P, sql::All<T>>);

impl<'a, P, T> From<ask::Ask<'a, P, sql::All<T>>> for List<'a, P, T> {
    fn from(ask: ask::Ask<'a, P, sql::All<T>>) -> Self {
        Self(ask)
    }
}

impl<P: args::Args, T: row::Read> dope_fiber::Await for List<'_, P, T> {
    type Output<'l> = Result<crate::Rows<'l, T>, crate::Error>;

    fn look<'l>(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
        _: dope_fiber::Loan<'l>,
    ) -> task::Poll<Self::Output<'l>> {
        use crate::db::run::cursor::Cursor;
        use std::task::ready;
        let run = ready!(self.get_mut().0.lend(turn))?;
        task::Poll::Ready(Ok(Cursor::new(run).into()))
    }
}
