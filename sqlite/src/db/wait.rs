use crate::conn::{home, link};
use dope::timer;
use dope_fiber::mutex;
use std::{task, time};

/// how long one who meets a lock goes on asking, and when he asks again
pub(crate) struct Wait {
    busy: time::Duration,
    end: Option<time::Duration>,
    due: time::Duration,
    delay: time::Duration,
}

impl Wait {
    pub(crate) const fn new(busy: time::Duration) -> Self {
        use crate::defaults::PAUSE;
        Self {
            busy,
            end: None,
            due: time::Duration::ZERO,
            delay: PAUSE,
        }
    }

    fn left(&mut self, now: time::Duration) -> Result<time::Duration, crate::Error> {
        let end = *self.end.get_or_insert(now.saturating_add(self.busy));
        let left = end.saturating_sub(now);
        if left.is_zero() {
            return Err(crate::Error::Busy);
        }
        Ok(left)
    }

    pub(crate) fn again(&mut self, now: time::Duration) -> Result<time::Duration, crate::Error> {
        use crate::defaults::LONGEST;
        let delay = self.delay.min(self.left(now)?);
        self.due = now + delay;
        self.delay = (self.delay * 2).min(LONGEST);
        Ok(delay)
    }

    pub(crate) fn poll(&self, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        if !self.due.is_zero() {
            let now = turn.now();
            let delay = self
                .due
                .saturating_sub(time::Duration::from_nanos(now.ns()));
            if !delay.is_zero() {
                turn.by(now.after(delay.into()));
                return task::Poll::Pending;
            }
        }
        task::Poll::Ready(())
    }

    pub(crate) fn pause<T>(
        &mut self,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Result<T, crate::Error>> {
        let now = turn.now().max(timer::Tick::now());
        let delay = self.again(time::Duration::from_nanos(now.ns()))?;
        turn.by(now.after(delay.into()));
        task::Poll::Pending
    }

    pub(crate) fn behind<T>(
        &mut self,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Result<T, crate::Error>> {
        let now = match self.end {
            Some(_) => turn.now(),
            None => turn.now().max(timer::Tick::now()),
        };
        let left = self.left(time::Duration::from_nanos(now.ns()))?;
        turn.by(now.after(left.into()));
        task::Poll::Pending
    }

    pub(crate) fn lock(
        &mut self,
        lock: &mut mutex::Lock<Box<link::Link>>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Result<home::Hand, crate::Error>> {
        use dope_fiber::Op;
        use std::{pin::Pin, task::ready};
        ready!(self.poll(turn));
        match Pin::new(lock).poll(turn) {
            task::Poll::Ready(Ok(link)) => {
                use crate::conn::home::Back;
                task::Poll::Ready(Ok(home::Hand::arm(link, Back)))
            }
            task::Poll::Ready(Err(full)) => task::Poll::Ready(Err(crate::Error::Full(full))),
            task::Poll::Pending => self.behind(turn),
        }
    }
}
