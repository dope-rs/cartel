use crate::{lane, sql};
use dope_fiber::ask::hold;
use std::marker;

pub(crate) mod begin;
pub(crate) mod point;
mod word;

pub(super) use word::Word;

#[must_use]
pub struct Transaction<S: crate::Catalog> {
    hold: hold::Hold<lane::Pg<S>>,
}

impl<S: crate::Catalog> Transaction<S> {
    pub(crate) const fn new(hold: hold::Hold<lane::Pg<S>>) -> Self {
        Self { hold }
    }

    pub fn commit(self) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        let word = Word::Commit;
        self.hold.last(word.ask(), word).into_owned()
    }

    pub fn rollback(self) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        let word = Word::Rollback;
        self.hold.last(word.ask(), word).into_owned()
    }

    #[dope_fiber::fiber]
    pub async fn resolve<T, E>(
        self,
        outcome: Result<T, E>,
    ) -> Result<T, sql::Failure<E, crate::Error>> {
        let end = if outcome.is_ok() {
            self.commit().await
        } else {
            self.rollback().await
        };
        sql::Failure::settle(outcome, end)
    }

    pub fn savepoint(
        &mut self,
    ) -> impl dope_fiber::Op<Output = Result<crate::Savepoint<'_, S>, crate::Error>> {
        use crate::db::tx::point::Save;
        Save::new(&self.hold, 0)
    }
}

impl<'a, 'h, S: crate::Catalog, Q> crate::Source<'a, Q> for &'h Transaction<S>
where
    Q: crate::Query<Answer: crate::Answer<Mode = ()>>,
    crate::Call<(&'h hold::Hold<lane::Pg<S>>, u8), ()>: crate::Source<'a, Q>,
{
    type Call = <crate::Call<(&'h hold::Hold<lane::Pg<S>>, u8), ()> as crate::Source<'a, Q>>::Call;

    fn start(self, params: Q::Params<'a>, pass: cartel_core::Pass) -> Self::Call {
        crate::Call((&self.hold, 0), marker::PhantomData::<()>).start(params, pass)
    }
}

impl<'a, 'h, S: crate::Catalog, Q, T> crate::Source<'a, Q> for &'h mut Transaction<S>
where
    Q: crate::Query<Answer = sql::Stream<T>>,
    crate::Call<(&'h hold::Hold<lane::Pg<S>>, u8), sql::Stream<T>>: crate::Source<'a, Q>,
{
    type Call = <crate::Call<(&'h hold::Hold<lane::Pg<S>>, u8), sql::Stream<T>> as crate::Source<
        'a,
        Q,
    >>::Call;

    fn start(self, params: Q::Params<'a>, pass: cartel_core::Pass) -> Self::Call {
        crate::Call((&self.hold, 0), marker::PhantomData::<sql::Stream<T>>).start(params, pass)
    }
}
