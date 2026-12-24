use crate::{
    db::run::ask,
    row, sql,
    stmt::{answer, args},
};

/// a part of a transaction that is undone alone
#[must_use = "a savepoint that is dropped is undone"]
pub struct Savepoint<'t, S> {
    tx: &'t mut crate::Transaction<S>,
    depth: usize,
}

impl<'t, S> Savepoint<'t, S> {
    pub(super) fn new(
        tx: &'t mut crate::Transaction<S>,
        depth: usize,
    ) -> Result<Self, crate::Error> {
        let depth = tx.lend()?.tx.point(depth)?;
        Ok(Self { tx, depth })
    }

    #[dope_fiber::fiber]
    pub async fn savepoint(&mut self) -> Result<Savepoint<'_, S>, crate::Error> {
        Savepoint::new(self.tx, self.depth)
    }

    /// what was written since goes, the savepoint stays
    #[dope_fiber::fiber]
    pub async fn rollback(&mut self) -> Result<(), crate::Error> {
        self.tx.lend()?.tx.back(self.depth)
    }

    /// what was written belongs to what lies around it
    #[dope_fiber::fiber]
    pub async fn release(self) -> Result<(), crate::Error> {
        use std::mem::forget;
        self.tx.lend()?.tx.release(self.depth)?;
        forget(self);
        Ok(())
    }
}

impl<S> Drop for Savepoint<'_, S> {
    fn drop(&mut self) {
        if let Ok(mut link) = self.tx.lend() {
            let _ = link.tx.enter(self.depth - 1);
        }
    }
}

impl<'c, 'p, S, Q> crate::Source<'p, Q> for &'c Savepoint<'_, S>
where
    Q: for<'a> crate::Query<Answer: answer::Answer<Mode = ()>, Params<'a>: args::Args>,
    S: crate::Catalog + crate::Holds<Q::Model>,
{
    type Call = <Q::Answer as answer::Answer>::Call<'c, Q::Params<'p>>;

    fn start(self, params: Q::Params<'p>, _: cartel_core::Pass) -> Self::Call {
        ask::Ask::within::<S, Q>(&self.tx.home, self.depth, params, self.tx.busy).into()
    }
}

impl<'c, 'p, S, Q, T> crate::Source<'p, Q> for &'c mut Savepoint<'_, S>
where
    T: row::Read,
    Q: for<'a> crate::Query<Answer = sql::Stream<T>, Params<'a>: args::Args>,
    S: crate::Catalog + crate::Holds<Q::Model>,
{
    type Call = crate::Stream<'c, Q::Params<'p>, T>;

    fn start(self, params: Q::Params<'p>, _: cartel_core::Pass) -> Self::Call {
        ask::Ask::within::<S, Q>(&self.tx.home, self.depth, params, self.tx.busy).into()
    }
}
