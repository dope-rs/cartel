use crate::feed;
use dope_fiber::ask;
use std::{pin, rc, task};

type Handle<P> = ask::Handle<feed::Feed<P>>;

/// one listener and the channels that he hears
pub struct Ear<P: feed::Post> {
    pub(super) inbox: feed::Inbox<P>,
    pub(super) last: Option<rc::Rc<feed::Issue<P>>>,
    to: Handle<P>,
}

impl<P: feed::Post> Ear<P> {
    #[dope_fiber::fiber]
    pub async fn open(
        to: Handle<P>,
        most: u32,
        name: feed::Name<P::Text>,
    ) -> Result<Self, P::Error> {
        let inbox = feed::Inbox::open(Fetch(to).await?, most as usize);
        let mut ear = Self {
            inbox: inbox.map_err(|_none| ask::Full(0))?,
            last: None,
            to,
        };
        ear.join(name).await?;
        Ok(ear)
    }

    #[dope_fiber::fiber]
    pub async fn join(&mut self, name: feed::Name<P::Text>) -> Result<(), P::Error> {
        let joined = self.inbox.join(&name);
        let mut joined = joined.map_err(|_none| ask::Full(0))?;
        self.settle(joined.end.take(), name).await?;
        joined.stay();
        Ok(())
    }

    #[dope_fiber::fiber]
    pub async fn leave(&mut self, name: feed::Name<P::Text>) -> Result<(), P::Error> {
        self.settle(self.inbox.leave(&name), name).await
    }

    #[dope_fiber::fiber]
    async fn settle(
        &self,
        end: Option<Result<(), P::Report>>,
        name: feed::Name<P::Text>,
    ) -> Result<(), P::Error> {
        match end {
            Some(end) => end.map_err(|report| feed::Gap::Refused(report).into()),
            None => {
                let asked = self.to.ask(name.clone(), Settled).await;
                match self.inbox.end(&name) {
                    Some(Ok(())) => Ok(()),
                    _ => asked,
                }
            }
        }
    }

    pub fn hear(&mut self) -> ask::Asked<feed::Next<'_, P>> {
        feed::Next::from(self).into()
    }
}

struct Fetch<P>(Handle<P>);

impl<P: feed::Post> dope_fiber::Op for Fetch<P> {
    type Output = Result<feed::Shared<P>, ask::Full>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let own = self.0.own(turn);
        task::Poll::Ready(own.map(|own| own.hub.clone()).ok_or(ask::Full(0)))
    }
}

struct Settled;

impl<P: feed::Post> ask::Shape<feed::Feed<P>> for Settled {
    type Up = ask::Bare;
    type View<'l> = ();
    type Owned = ();
    type Error = P::Error;

    fn view(end: Result<(), P::Report>, _: &[u8]) -> Result<(), P::Error> {
        end.map_err(|report| feed::Gap::Refused(report).into())
    }

    fn to_owned((): ()) -> Result<(), P::Error> {
        Ok(())
    }

    fn is_kept(&self) -> bool {
        false
    }
}
