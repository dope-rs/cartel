use crate::{
    conn::{home, sealed::program},
    stmt::{args, owned},
};
use dope_fiber::time;
use std::{pin, task};

pub(crate) mod ask;
pub(crate) mod cursor;
pub(crate) mod list;
pub(crate) mod rows;
pub(crate) mod stream;

#[must_use = "a query runs when it is awaited"]
pub struct Run<'a, P, A: owned::Owned> {
    ask: ask::Ask<'a, P, A>,
    active: Option<(home::Hand, program::Stand, A::Held)>,
}

impl<P, A: owned::Owned> Unpin for Run<'_, P, A> {}

impl<'a, P, A: owned::Owned> From<ask::Ask<'a, P, A>> for Run<'a, P, A> {
    fn from(ask: ask::Ask<'a, P, A>) -> Self {
        Self { ask, active: None }
    }
}

impl<P, A: owned::Owned> Drop for Run<'_, P, A> {
    fn drop(&mut self) {
        if let Some((mut link, stand, _own)) = self.active.take() {
            link.fault(stand.leave(), crate::Error::Closed);
        }
    }
}

impl<P: args::Args, A: owned::Owned> dope_fiber::Op for Run<'_, P, A> {
    type Output = Result<A::Own, crate::Error>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let run = self.get_mut();
        let (mut link, stand, mut own) = match run.active.take() {
            Some((link, stand, own)) => {
                link.tx.db.clock.begin();
                (link, Some(stand), own)
            }
            None => {
                use std::task::ready;
                let (link, stand) = ready!(run.ask.start(turn))?;
                (link, stand, A::NONE)
            }
        };
        let end = match stand {
            Some(stand) => link.rows::<A>(stand, &mut own),
            None => Ok(None),
        };
        match end {
            Ok(Some(stand)) => {
                use dope::timer::Span;
                run.active = Some((link, stand, own));
                // at once: this turn has lasted the clock's millisecond
                turn.by(turn.now().after(Span::ZERO));
                task::Poll::Pending
            }
            Ok(None) => {
                let changed = link.changed::<A>();
                run.ask.end();
                task::Poll::Ready(A::end(own, changed))
            }
            Err(error) => run.ask.again(turn, &link, error),
        }
    }

    fn late(self: pin::Pin<&mut Self>, _: &mut dope_fiber::Turn<'_>) -> time::Late<Self::Output> {
        if self.ask.is_kept && self.ask.is_over() {
            time::Late::Sent
        } else {
            time::Late::Unsent
        }
    }

    fn is_kept(&self) -> bool {
        self.ask.is_kept
    }
}
