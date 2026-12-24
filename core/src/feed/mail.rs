use crate::feed::{self, topic};
use dope_fiber::notify;
use o3::{data::line, proof::outcome};
use std::{collections, mem, rc};

const ROOM: usize = 32;

pub(super) type Heard<P> = Result<rc::Rc<feed::Issue<P>>, feed::Gap<<P as feed::Post>::Report>>;

#[derive(Default)]
struct Hole {
    is_lost: bool,
    missed: u64,
}

impl Hole {
    fn add(&mut self, other: &Self) {
        self.is_lost |= other.is_lost;
        self.missed += other.missed;
    }

    fn take<R>(&mut self) -> Option<feed::Gap<R>> {
        use std::num::NonZeroU64;
        if mem::take(&mut self.is_lost) {
            return Some(feed::Gap::Lost);
        }
        NonZeroU64::new(mem::take(&mut self.missed)).map(feed::Gap::Missed)
    }
}

pub(super) struct Kept<P> {
    items: collections::VecDeque<(Hole, rc::Rc<feed::Issue<P>>)>,
    hole: Hole,
    size: usize,
    pub(super) most: usize,
}

impl<P: feed::Post> Kept<P> {
    pub(super) const fn new(most: usize) -> Self {
        Self {
            items: collections::VecDeque::new(),
            hole: Hole {
                is_lost: false,
                missed: 0,
            },
            size: 0,
            most,
        }
    }

    fn front(&mut self) -> &mut Hole {
        match self.items.front_mut() {
            Some((hole, _)) => hole,
            None => &mut self.hole,
        }
    }

    fn fit(&mut self, size: usize) {
        while self.size + size > self.most
            && let Some((hole, post)) = self.items.pop_front()
        {
            self.size -= post.size;
            let next = self.front();
            next.add(&hole);
            next.missed += 1;
        }
    }

    pub(super) fn put(&mut self, post: &rc::Rc<feed::Issue<P>>) {
        if post.size > self.most {
            self.hole.missed += 1;
            return;
        }
        self.fit(post.size);
        self.size += post.size;
        self.items
            .push_back((mem::take(&mut self.hole), post.clone()));
    }

    pub(super) const fn miss(&mut self) {
        self.hole.missed += 1;
    }

    pub(super) fn join(&mut self, other: Self) {
        if !other.items.is_empty() {
            let mut news = other.items.into_iter().peekable();
            for (hole, post) in mem::take(&mut self.items) {
                while let Some(new) = news.next_if(|(_hole, new)| new.count < post.count) {
                    self.items.push_back(new);
                }
                self.items.push_back((hole, post));
            }
            for (mut hole, post) in news {
                hole.add(&mem::take(&mut self.hole));
                self.items.push_back((hole, post));
            }
        }
        self.hole.add(&other.hole);
        self.size += other.size;
        self.fit(0);
    }

    fn take(&mut self) -> Option<Heard<P>> {
        if let Some(gap) = self.front().take() {
            return Some(Err(gap));
        }
        let (_, post) = self.items.pop_front()?;
        self.size -= post.size;
        if self.items.is_empty() && self.items.capacity() > ROOM {
            self.items = collections::VecDeque::new();
        }
        Some(Ok(post))
    }
}

pub(super) struct Mail<P: feed::Post> {
    pub(super) kept: Kept<P>,
    pub(super) seats: line::Line<topic::Seat<P>, 1>,
    /// so many of his channels do not stand again yet; behind the last he is told once more that something is lost
    pub(super) owes: usize,
    refused: Vec<P::Report>,
    pub(super) waker: notify::Waker,
}

impl<P: feed::Post> Mail<P> {
    pub(super) fn new(most: usize) -> Self {
        Self {
            kept: Kept::new(most),
            seats: line::Line::BLANK,
            owes: 0,
            refused: Vec::new(),
            waker: notify::Waker::new(),
        }
    }

    pub(super) fn put(&mut self, post: &rc::Rc<feed::Issue<P>>) {
        self.kept.put(post);
        self.waker.wake();
    }

    pub(super) fn miss(&mut self) {
        self.kept.miss();
        self.waker.wake();
    }

    pub(super) fn lose(&mut self) {
        self.kept.hole.is_lost = true;
        self.waker.wake();
    }

    pub(super) fn refuse(&mut self, report: P::Report) {
        self.refused.push(report);
        self.waker.wake();
    }

    pub(super) fn take(&mut self) -> Option<Heard<P>> {
        match self.refused.pop() {
            Some(report) => Some(Err(feed::Gap::Refused(report))),
            None => self.kept.take(),
        }
    }

    /// one of them stands, or is his no longer
    pub(super) fn stands(&mut self) {
        if self.owes == 0 {
            return;
        }
        self.owes -= 1;
        if self.owes == 0 && !self.seats.is_empty() {
            self.lose();
        }
    }

    pub(super) fn seat(
        &self,
        seats: &line::Rows<topic::Seat<P>, 2>,
        topic: line::Key<topic::Topic<P>>,
    ) -> Option<line::Key<topic::Seat<P>>> {
        let mut mine = self.seats.iter(seats);
        let (at, _) = mine.find(|(_at, seat)| seat.topic == topic)?;
        Some(at)
    }
}

pub(super) struct Mails<P: feed::Post> {
    pub(super) stock: feed::Stock<Mail<P>, 1>,
    pub(super) mosts: collections::BTreeMap<usize, usize>,
}

impl<P: feed::Post> Mails<P> {
    pub(super) fn open(&mut self, most: usize) -> Result<line::Key<Mail<P>>, outcome::Depleted> {
        let at = self.stock.put(Mail::new(most))?;
        *self.mosts.entry(most).or_default() += 1;
        Ok(at)
    }

    pub(super) fn close(&mut self, at: line::Key<Mail<P>>) {
        use std::{collections::btree_map::Entry, mem::replace};
        let mail = replace(&mut self.stock.rows[at], Mail::new(0));
        if let Entry::Occupied(mut same) = self.mosts.entry(mail.kept.most) {
            *same.get_mut() -= 1;
            if *same.get() == 0 {
                same.remove();
            }
        }
        self.stock.spare(at);
    }
}
