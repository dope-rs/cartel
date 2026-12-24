use crate::feed;
use dope_fiber::ask::part;
use std::{pin, task};

/// waits for the next message of a listener
pub struct Next<'a, P: feed::Post>(Option<&'a mut feed::Ear<P>>);

impl<'a, P: feed::Post> From<&'a mut feed::Ear<P>> for Next<'a, P> {
    fn from(ear: &'a mut feed::Ear<P>) -> Self {
        Self(Some(ear))
    }
}

impl<'a, P: feed::Post> part::Try for Next<'a, P> {
    type Kind = part::Lends;
    type Part = &'a P;
    type Good<'l> = P::View<'a>;
    type Owned = P::Owned;
    type Bad = P::Error;

    fn step(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Result<&'a P, P::Error>> {
        use dope_fiber::ask::Full;
        let ear = self.0.take().ok_or(Full(0))?;
        match ear.inbox.take(turn.wake()) {
            None => {
                self.0 = Some(ear);
                task::Poll::Pending
            }
            Some(Ok(post)) => task::Poll::Ready(Ok(&ear.last.insert(post).post)),
            Some(Err(gap)) => task::Poll::Ready(Err(gap.into())),
        }
    }

    fn lend<'l>(
        post: &'a P,
        _: &mut dope_fiber::Turn<'_>,
        _: dope_fiber::Loan<'l>,
    ) -> Result<P::View<'a>, P::Error> {
        Ok(post.view())
    }

    fn to_owned(view: P::View<'a>) -> Result<P::Owned, P::Error> {
        Ok(P::to_owned(view))
    }
}
