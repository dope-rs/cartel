use crate::feed::{self, mail};
use dope::wake;
use o3::{data::line, proof::outcome};

/// the place of one listener in the hub, and his mail
pub struct Inbox<P: feed::Post> {
    pub(super) hub: feed::Shared<P>,
    pub(super) at: line::Key<mail::Mail<P>>,
}

impl<P: feed::Post> Drop for Inbox<P> {
    fn drop(&mut self) {
        let hub = &mut *self.hub.borrow_mut();
        hub.mails.stock.rows[self.at].owes = 0;
        while let Some(seat) = hub.mails.stock.rows[self.at].seats.front() {
            hub.free(seat);
        }
        hub.mails.close(self.at);
    }
}

impl<P: feed::Post> Inbox<P> {
    #[doc(hidden)]
    pub fn open(hub: feed::Shared<P>, most: usize) -> Result<Self, outcome::Depleted> {
        let at = hub.borrow_mut().mails.open(most)?;
        Ok(Self { hub, at })
    }

    pub fn join(
        &self,
        name: &feed::Name<P::Text>,
    ) -> Result<feed::Joined<'_, P>, outcome::Depleted> {
        use crate::feed::{mail::Kept, topic::Seat};
        let hub = &mut *self.hub.borrow_mut();
        let topic = hub.topics.make(name)?;
        let mail = &mut hub.mails.stock.rows[self.at];
        if mail.seat(&hub.seats.stock.rows, topic).is_some() {
            let end = hub.topics.stock.rows[topic].end();
            return Ok(feed::Joined::new(self, None, end));
        }
        let seat = hub.seats.put(Seat {
            topic,
            at: self.at,
            fresh: Some(Box::new(Kept::new(mail.kept.most))),
        });
        if let Ok(seat) = seat {
            use crate::feed::topic::State;
            let row = &mut hub.topics.stock.rows[topic];
            if row.state == State::On {
                row.refused = None;
            }
            row.fresh.push_back(&mut hub.seats.stock.rows, seat);
            mail.seats.push_back(&mut hub.seats.stock.rows, seat);
        }
        let end = hub.look(topic);
        Ok(feed::Joined::new(self, Some(seat?), end))
    }

    #[doc(hidden)]
    pub fn leave(&self, name: &feed::Name<P::Text>) -> Option<Result<(), P::Report>> {
        let hub = &mut *self.hub.borrow_mut();
        let Some(topic) = hub.topics.find(name.is_glob, &name.text) else {
            return Some(Ok(()));
        };
        match hub.mails.stock.rows[self.at].seat(&hub.seats.stock.rows, topic) {
            Some(seat) => hub.free(seat),
            None => hub.topics.stock.rows[topic].end(),
        }
    }

    #[doc(hidden)]
    pub fn end(&self, name: &feed::Name<P::Text>) -> Option<Result<(), P::Report>> {
        self.hub.borrow().end(name)
    }

    pub fn take(&self, wake: wake::Wake<'_>) -> Option<mail::Heard<P>> {
        let mail = &mut self.hub.borrow_mut().mails.stock.rows[self.at];
        let heard = mail.take();
        if heard.is_none() {
            mail.waker.register(wake);
        }
        heard
    }
}
