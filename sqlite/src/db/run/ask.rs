use crate::{
    conn::{home, link, sealed::program},
    db::wait,
    stmt::{answer, args, index},
};
use dope_fiber::mutex;
use std::{task, time};

/// where a statement gets the connection
pub(crate) enum Way<'a> {
    /// in the line of all who want it
    Line(mutex::Lock<Box<link::Link>>),
    /// at the home of its transaction, for this depth
    Tx(&'a home::Home, usize),
}

pub struct Ask<'a, P, A> {
    way: Way<'a>,
    index: index::Index<A>,
    params: Option<P>,
    wait: wait::Wait,
    pub(super) is_kept: bool,
}

impl<P, A> Unpin for Ask<'_, P, A> {}

impl<'a, P, A: answer::Answer> Ask<'a, P, A> {
    pub(crate) const fn new<S, Q>(way: Way<'a>, params: P, busy: time::Duration) -> Self
    where
        S: crate::Catalog + crate::Holds<Q::Model>,
        Q: for<'p> crate::Query<Params<'p>: args::Args, Answer = A>,
    {
        use crate::Stmt;
        Self {
            is_kept: Stmt::is_write::<Q>() && matches!(way, Way::Line(..)),
            way,
            index: index::Index::of::<S, Q>(),
            params: Some(params),
            wait: wait::Wait::new(busy),
        }
    }

    pub(crate) const fn within<S, Q>(
        home: &'a home::Home,
        depth: usize,
        params: P,
        busy: time::Duration,
    ) -> Self
    where
        S: crate::Catalog + crate::Holds<Q::Model>,
        Q: for<'p> crate::Query<Params<'p>: args::Args, Answer = A>,
    {
        Self::new::<S, Q>(Way::Tx(home, depth), params, busy)
    }
}

impl<P, A> Ask<'_, P, A> {
    pub(super) const fn is_over(&self) -> bool {
        self.params.is_none()
    }

    pub(super) fn end(&mut self) {
        self.params = None;
    }

    pub(super) fn again<T>(
        &mut self,
        turn: &mut dope_fiber::Turn<'_>,
        link: &home::Hand,
        error: crate::Error,
    ) -> task::Poll<Result<T, crate::Error>> {
        if matches!(error, crate::Error::Busy) && link.tx.db.is_idle() {
            return self.wait.pause(turn);
        }
        self.end();
        task::Poll::Ready(Err(error))
    }
}

impl<P: args::Args, A: answer::Answer> Ask<'_, P, A> {
    pub(super) fn start(
        &mut self,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Result<(home::Hand, Option<program::Stand>), crate::Error>> {
        let Some(params) = &self.params else {
            return task::Poll::Ready(Err(crate::Error::Closed));
        };
        let (mut link, depth) = match &mut self.way {
            Way::Line(lock) => {
                use crate::conn::tx::Tx;
                (task::ready!(self.wait.lock(lock, turn))?, Tx::NONE)
            }
            Way::Tx(home, depth) => {
                task::ready!(self.wait.poll(turn));
                let Some(link) = home.lend() else {
                    use dope::timer::Span;
                    // one beside it has the connection: looks again with the clock's next millisecond
                    turn.by(turn.now().after(Span::ZERO));
                    return self.wait.behind(turn);
                };
                (link, *depth)
            }
        };
        if let Err(error) = link.tx.enter(depth) {
            return self.again(turn, &link, error);
        }
        match link.start(self.index, params) {
            Ok(stand) => task::Poll::Ready(Ok((link, stand))),
            Err(error) => self.again(turn, &link, error),
        }
    }

    pub(super) fn lend(
        &mut self,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Result<Option<(home::Hand, program::Stand)>, crate::Error>> {
        let (link, stand) = task::ready!(self.start(turn))?;
        if stand.is_none() {
            self.end();
        }
        task::Poll::Ready(Ok(stand.map(|stand| (link, stand))))
    }
}
