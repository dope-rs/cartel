use crate::{
    conn::{home, sealed::program},
    db::run::ask,
    row, sql,
    stmt::args,
};
use std::{pin, task};

/// the rows of a read one by one, and what else is to be done between them: a write has none
///
/// ```compile_fail,E0080
/// # #[derive(sqlite::Table)]
/// # struct Row { id: i64 }
/// #[sqlite::queries]
/// impl Row {
///     fn add(id: i64) -> Stream<i64> { "INSERT INTO rows VALUES($1) RETURNING id" }
/// }
/// ```
#[must_use = "a stream reads when its `next` is awaited"]
pub struct Stream<'a, P, T> {
    ask: ask::Ask<'a, P, sql::Stream<T>>,
    run: Option<(home::Hand, program::Stand)>,
}

impl<'a, P, T> From<ask::Ask<'a, P, sql::Stream<T>>> for Stream<'a, P, T> {
    fn from(ask: ask::Ask<'a, P, sql::Stream<T>>) -> Self {
        Self { ask, run: None }
    }
}

impl<P, T> Drop for Stream<'_, P, T> {
    fn drop(&mut self) {
        if let Some((mut link, stand)) = self.run.take() {
            link.put(stand.leave());
        }
    }
}

impl<P: args::Args, T: row::Read> Stream<'_, P, T> {
    pub fn next<'r>(
        &'r mut self,
    ) -> impl dope_fiber::Op<Output = Result<Option<T::View<'r>>, crate::Error>> {
        Read(Some(self))
    }

    fn step(&mut self, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<Result<(), crate::Error>> {
        let Some((link, _)) = &self.run else {
            use std::task::ready;
            self.run = ready!(self.ask.lend(turn))?;
            return task::Poll::Ready(Ok(()));
        };
        link.tx.db.clock.begin();
        link.active.room.set(link.limits.bytes);
        let Some((mut link, last, code)) = program::Stand::next(&mut self.run, true) else {
            return task::Poll::Ready(Ok(()));
        };
        self.ask.end();
        task::Poll::Ready(link.over(last, code))
    }
}

struct Read<'r, 'a, P, T>(Option<&'r mut Stream<'a, P, T>>);

impl<'r, P: args::Args, T: row::Read> dope_fiber::Op for Read<'r, '_, P, T> {
    type Output = Result<Option<T::View<'r>>, crate::Error>;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let Some(stream) = self.0.take() else {
            return task::Poll::Ready(Err(crate::Error::Closed));
        };
        if stream.step(turn)?.is_pending() {
            self.0 = Some(stream);
            return task::Poll::Pending;
        }
        let Some((link, stand)) = &mut stream.run else {
            return task::Poll::Ready(Ok(None));
        };
        task::Poll::Ready(Ok(Some(stand.line(&link.active.room).view::<T>()?)))
    }
}
