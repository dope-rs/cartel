use crate::{
    conn::{home, tx},
    db::{run::ask, wait},
    row, sql,
    stmt::{answer, args},
};
use std::{marker, pin, task};

/// what its statements write is seen by others after `commit`
#[must_use = "a transaction that is dropped is undone"]
pub struct Transaction<S> {
    pub(super) home: home::Home,
    pub(super) busy: std::time::Duration,
    model: marker::PhantomData<fn() -> S>,
}

impl<S> Transaction<S> {
    /// the connection comes to this home as soon as the hand that began it ends
    pub(super) fn new(link: &home::Hand) -> Self {
        Self {
            home: link.home.clone(),
            busy: link.limits.busy_timeout,
            model: marker::PhantomData,
        }
    }

    pub(super) fn lend(&self) -> Result<home::Hand, crate::Error> {
        self.home.lend().ok_or(crate::Error::Closed)
    }

    pub fn commit(self) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        End {
            wait: wait::Wait::new(self.busy),
            tx: Some(self),
        }
    }

    #[dope_fiber::fiber]
    pub async fn rollback(self) -> Result<(), crate::Error> {
        self.lend()?.tx.undo()
    }

    /// commits for `Ok`, undoes for `Err`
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

    #[dope_fiber::fiber]
    pub async fn savepoint(&mut self) -> Result<crate::Savepoint<'_, S>, crate::Error> {
        crate::Savepoint::new(self, tx::Tx::WHOLE)
    }
}

impl<S> Drop for Transaction<S> {
    fn drop(&mut self) {
        if let Some(mut link) = self.home.take() {
            let _ = link.tx.undo();
        }
    }
}

struct End<S> {
    tx: Option<Transaction<S>>,
    wait: wait::Wait,
}

impl<S> dope_fiber::Op for End<S> {
    type Output = Result<(), crate::Error>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use crate::conn::control::Control;
        use std::task::ready;
        let this = self.get_mut();
        ready!(this.wait.poll(turn));
        let mut link = this.tx.as_ref().ok_or(crate::Error::Closed)?.lend()?;
        let whole = link.tx.enter(tx::Tx::WHOLE);
        let mut end = whole.and_then(|()| link.tx.control(Control::Commit));
        if matches!(end, Err(crate::Error::Busy)) {
            end = ready!(this.wait.pause(turn));
        }
        let end = end.map_err(|error| link.tx.failed(error));
        this.tx = None;
        task::Poll::Ready(end)
    }

    fn late(
        self: pin::Pin<&mut Self>,
        _: &mut dope_fiber::Turn<'_>,
    ) -> dope_fiber::time::Late<Self::Output> {
        if self.tx.is_none() {
            dope_fiber::time::Late::Sent
        } else {
            dope_fiber::time::Late::Unsent
        }
    }

    fn is_kept(&self) -> bool {
        true
    }
}

impl<'c, 'p, S, Q> crate::Source<'p, Q> for &'c Transaction<S>
where
    Q: for<'a> crate::Query<Answer: answer::Answer<Mode = ()>, Params<'a>: args::Args>,
    S: crate::Catalog + crate::Holds<Q::Model>,
{
    type Call = <Q::Answer as answer::Answer>::Call<'c, Q::Params<'p>>;

    fn start(self, params: Q::Params<'p>, _: cartel_core::Pass) -> Self::Call {
        ask::Ask::within::<S, Q>(&self.home, tx::Tx::WHOLE, params, self.busy).into()
    }
}

impl<'c, 'p, S, Q, T> crate::Source<'p, Q> for &'c mut Transaction<S>
where
    T: row::Read,
    Q: for<'a> crate::Query<Answer = sql::Stream<T>, Params<'a>: args::Args>,
    S: crate::Catalog + crate::Holds<Q::Model>,
{
    type Call = crate::Stream<'c, Q::Params<'p>, T>;

    fn start(self, params: Q::Params<'p>, _: cartel_core::Pass) -> Self::Call {
        ask::Ask::within::<S, Q>(&self.home, tx::Tx::WHOLE, params, self.busy).into()
    }
}
