use crate::feed::{self, topic};
use o3::data::line;

/// a channel that a listener asks for; dropped before the server says yes, it is given up
pub struct Joined<'a, P: feed::Post> {
    inbox: &'a feed::Inbox<P>,
    seat: Option<line::Key<topic::Seat<P>>>,
    #[doc(hidden)]
    pub end: Option<Result<(), P::Report>>,
}

impl<P: feed::Post> Drop for Joined<'_, P> {
    fn drop(&mut self) {
        if let Some(at) = self.seat.take() {
            self.inbox.hub.borrow_mut().free(at);
        }
    }
}

impl<'a, P: feed::Post> Joined<'a, P> {
    pub(super) const fn new(
        inbox: &'a feed::Inbox<P>,
        seat: Option<line::Key<topic::Seat<P>>>,
        end: Option<Result<(), P::Report>>,
    ) -> Self {
        Self { inbox, seat, end }
    }

    #[doc(hidden)]
    pub fn stay(mut self) {
        let Some(at) = self.seat.take() else {
            return;
        };
        let hub = &mut *self.inbox.hub.borrow_mut();
        let seat = &mut hub.seats.stock.rows[at];
        if let Some(fresh) = seat.fresh.take() {
            hub.mails.stock.rows[seat.at].kept.join(*fresh);
            let topic = &mut hub.topics.stock.rows[seat.topic];
            let rows = &mut hub.seats.stock.rows;
            topic.seats.take(&mut topic.fresh, rows, at);
        }
    }
}
