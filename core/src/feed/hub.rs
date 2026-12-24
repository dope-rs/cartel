use crate::feed::{self, mail, topic};
use dope_fiber::notify;
use o3::data::line;
use std::{collections, rc};

/// who hears which channel, on one worker
#[doc(hidden)]
pub struct Hub<P: feed::Post> {
    pub(super) topics: topic::Topics<P>,
    pub(super) seats: topic::Seats<P>,
    pub(super) mails: mail::Mails<P>,
    due: collections::VecDeque<line::Key<topic::Topic<P>>>,
    asked: collections::VecDeque<line::Key<topic::Topic<P>>>,
    count: u64,
    pub(super) row: notify::Waker,
}

impl<P: feed::Post> Default for Hub<P> {
    fn default() -> Self {
        use crate::feed::Stock;
        use std::collections::BTreeMap;
        Self {
            topics: topic::Topics {
                names: [const { BTreeMap::new() }; 2],
                stock: Stock::BLANK,
            },
            seats: topic::Seats {
                stock: Stock::BLANK,
                used: 0,
            },
            mails: mail::Mails {
                stock: Stock::BLANK,
                mosts: BTreeMap::new(),
            },
            due: collections::VecDeque::new(),
            asked: collections::VecDeque::new(),
            count: 0,
            row: notify::Waker::new(),
        }
    }
}

impl<P: feed::Post> Hub<P> {
    pub(super) fn end(&self, name: &feed::Name<P::Text>) -> Option<Result<(), P::Report>> {
        match self.topics.find(name.is_glob, &name.text) {
            Some(at) => self.topics.stock.rows[at].end(),
            None => Some(Ok(())),
        }
    }

    pub fn most(&self) -> usize {
        match self.mails.mosts.last_key_value() {
            Some((most, _)) => *most,
            None => 0,
        }
    }

    pub const fn is_empty(&self) -> bool {
        self.seats.used == 0
    }

    pub(super) fn is_quiet(&self) -> bool {
        self.asked.is_empty()
    }

    pub(super) fn name(&self, at: line::Key<topic::Topic<P>>) -> &feed::Name<P::Text> {
        &self.topics.stock.rows[at].name
    }

    pub(super) fn next(&mut self) -> Option<(line::Key<topic::Topic<P>>, bool)> {
        while let Some(&at) = self.due.front() {
            let topic = &mut self.topics.stock.rows[at];
            if let Some(is_on) = topic.needs() {
                return Some((at, is_on));
            }
            topic.is_due = false;
            self.due.pop_front();
            if topic.is_idle() {
                self.topics.spare(at);
            }
        }
        None
    }

    pub(super) fn sent(&mut self, at: line::Key<topic::Topic<P>>, is_on: bool) {
        let topic = &mut self.topics.stock.rows[at];
        topic.is_due = false;
        topic.state = if is_on {
            feed::topic::State::Asked
        } else {
            feed::topic::State::Quit
        };
        self.due.pop_front();
        self.asked.push_back(at);
    }

    pub fn told(&mut self, said: feed::Said<'_, P>) -> Result<(), feed::Unasked> {
        let at = self.asked.pop_front().ok_or(feed::Unasked)?;
        let topic = &mut self.topics.stock.rows[at];
        let is_on = topic.state == feed::topic::State::Asked;
        let refused = match said {
            feed::Said::Refused(report) => Some(report),
            feed::Said::Done { is_on: is, name } => {
                let wanted = (topic.name.is_glob, &*topic.name.text);
                if is != is_on || name.is_some_and(|name| name != wanted) {
                    return Err(feed::Unasked);
                }
                None
            }
        };
        topic.state = if is_on == refused.is_none() {
            feed::topic::State::On
        } else {
            feed::topic::State::Off
        };
        topic.refused = refused.filter(|_report| is_on || !topic.is_used());
        if is_on && let Some(report) = &topic.refused {
            while let Some(first) = topic.seats.front()
                && let Some(seat) = self.seats.retire(&mut topic.seats, first)
            {
                let mail = &mut self.mails.stock.rows[seat.at];
                mail.refuse(report.clone());
                mail.seats.remove(&mut self.seats.stock.rows, first);
                mail.stands();
            }
        }
        for (_, seat) in topic.seats.iter(&self.seats.stock.rows) {
            self.mails.stock.rows[seat.at].stands();
        }
        self.look(at);
        Ok(())
    }

    pub fn post(&mut self, post: P) {
        let (is_glob, name) = post.name();
        let Some(at) = self.topics.find(is_glob, name) else {
            return;
        };
        let topic = &self.topics.stock.rows[at];
        let post = rc::Rc::new(feed::Issue::new(self.count, post));
        self.count += 1;
        for (_, seat) in topic.seats.iter(&self.seats.stock.rows) {
            self.mails.stock.rows[seat.at].put(&post);
        }
        if !topic.fresh.is_empty() {
            self.early(at, Some(&post));
        }
    }

    pub fn miss(&mut self, is_glob: bool, name: &P::Text) {
        let Some(at) = self.topics.find(is_glob, name) else {
            return;
        };
        for (_, seat) in self.topics.stock.rows[at]
            .seats
            .iter(&self.seats.stock.rows)
        {
            self.mails.stock.rows[seat.at].miss();
        }
        self.early(at, None);
    }

    #[cold]
    fn early(&mut self, at: line::Key<topic::Topic<P>>, post: Option<&rc::Rc<feed::Issue<P>>>) {
        let mut seats = self.topics.stock.rows[at]
            .fresh
            .walk(&mut self.seats.stock.rows);
        while let Some((_, seat)) = seats.step() {
            match (&mut seat.fresh, post) {
                (Some(kept), Some(post)) => kept.put(post),
                (Some(kept), None) => kept.miss(),
                (None, _) => {}
            }
        }
    }

    pub fn lost(&mut self) -> usize {
        let mut stood = 0;
        self.asked.clear();
        self.due.clear();
        for (_, seat) in self.seats.stock.rows.iter_mut() {
            if let Some(kept) = &mut seat.fresh {
                use crate::feed::mail::Kept;
                **kept = Kept::new(kept.most);
            }
        }
        for (_, mail) in self.mails.stock.rows.iter_mut() {
            let seats = mail.seats.iter(&self.seats.stock.rows);
            mail.owes = seats.filter(|(_at, seat)| seat.fresh.is_none()).count();
            if mail.owes != 0 {
                mail.lose();
            }
        }
        for names in &mut self.topics.names {
            names.retain(|_text, at| {
                let topic = &mut self.topics.stock.rows[*at];
                stood += usize::from(topic.state == feed::topic::State::On);
                topic.state = feed::topic::State::Off;
                topic.refused = None;
                topic.is_due = topic.is_used();
                if topic.is_due {
                    self.due.push_back(*at);
                    return true;
                }
                self.topics.stock.spare(*at);
                false
            });
        }
        stood
    }

    pub(super) fn look(&mut self, at: line::Key<topic::Topic<P>>) -> Option<Result<(), P::Report>> {
        let topic = &mut self.topics.stock.rows[at];
        if topic.needs().is_some() {
            use std::mem::replace;
            if !replace(&mut topic.is_due, true) {
                self.due.push_back(at);
                self.row.wake();
            }
            return None;
        }
        if topic.is_idle() {
            self.topics.spare(at);
            return Some(Ok(()));
        }
        topic.end()
    }

    pub(super) fn free(&mut self, at: line::Key<topic::Seat<P>>) -> Option<Result<(), P::Report>> {
        let seat = &mut self.seats.stock.rows[at];
        let is_fresh = seat.fresh.take().is_some();
        let (topic, mail) = (seat.topic, &mut self.mails.stock.rows[seat.at]);
        mail.seats.remove(&mut self.seats.stock.rows, at);
        let row = &mut self.topics.stock.rows[topic];
        if !is_fresh && row.state != feed::topic::State::On {
            mail.stands();
        }
        let line = if is_fresh {
            &mut row.fresh
        } else {
            &mut row.seats
        };
        self.seats.retire(line, at);
        self.look(topic)
    }
}
