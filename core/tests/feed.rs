//! who hears what: the hub of a worker beside a model of its server and its listeners

pub mod common;

use cartel_core::feed;
use dope::wake;
use std::{cell, collections, mem, ops, rc};

enum Wire {
    Told(usize, bool, Option<usize>),
    Post(common::post::Post),
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum Seat {
    #[default]
    None,
    New,
    Held,
}

#[derive(Default)]
struct Ear {
    inbox: Option<feed::Inbox<common::post::Post>>,
    /// so many bytes are kept for him at the most
    most: usize,
    seats: [Seat; 4],
    due: Due,
    fresh: Vec<(usize, usize)>,
    loss: Loss,
    last: usize,
}

/// what he is still to hear: the messages by their numbers, and of how many things he hears no more than that
#[derive(Default)]
struct Due {
    posts: collections::BTreeMap<usize, usize>,
    missed: usize,
    refused: usize,
}

/// what a lost connection means to a listener
#[derive(Default)]
struct Loss {
    /// his channels that do not stand again yet
    away: collections::BTreeSet<usize>,
    /// how often he was to be told since he had heard all, and how often he was: two may become one
    told: (usize, usize),
}

impl Ear {
    /// this channel stands again, or is his no longer
    fn stands(&mut self, at: usize) {
        let is_last = self.loss.away.remove(&at) && self.loss.away.is_empty();
        if is_last && self.seats.iter().any(|seat| *seat != Seat::None) {
            self.loss.told.0 += 1;
        }
    }
}

struct World {
    hub: rc::Rc<cell::RefCell<feed::Hub<common::post::Post>>>,
    bell: wake::Bell,
    ears: Vec<Ear>,
    server: Server,
    count: Count,
    dice: dope_test::Dice,
}

#[derive(Default)]
struct Server {
    words: collections::VecDeque<(usize, bool)>,
    said: collections::VecDeque<Wire>,
    is_on: [bool; 4],
    denies: [bool; 4],
    holds: [bool; 4],
    refused: [bool; 4],
    /// the last word that was to begin it was refused
    shut: [bool; 4],
}

#[derive(Default)]
struct Count {
    posts: usize,
    losses: usize,
    heard: usize,
    gaps: usize,
    left: usize,
}

impl World {
    fn new(seed: u64) -> Self {
        Self {
            hub: rc::Rc::default(),
            bell: wake::Bell::new().expect("bell"),
            ears: Vec::new(),
            server: Server::default(),
            count: Count::default(),
            dice: dope_test::Dice(seed),
        }
    }

    fn open(&mut self, most: usize) {
        let inbox = feed::Inbox::open(self.hub.clone(), most).expect("room");
        self.ears.push(Ear {
            inbox: Some(inbox),
            most,
            ..Ear::default()
        });
    }

    fn join(&mut self, which: usize, at: usize, steps: usize, loses: bool) {
        let Some(inbox) = self.ears[which].inbox.take() else {
            return;
        };
        self.settle(&inbox, which, at, steps, loses);
        self.ears[which].inbox = Some(inbox);
    }

    fn settle(
        &mut self,
        inbox: &feed::Inbox<common::post::Post>,
        which: usize,
        at: usize,
        steps: usize,
        loses: bool,
    ) {
        let joined = inbox.join(&common::post::Post::at(at)).expect("room");
        let is_new = self.ears[which].seats[at] == Seat::None;
        assert_eq!(joined.end, inbox.end(&common::post::Post::at(at)));
        if !is_new {
            return;
        }
        self.ears[which].seats[at] = Seat::New;
        for _ in 0..steps {
            self.step(loses);
        }
        if steps == 0 {
            self.quiet();
        }
        let end = inbox.end(&common::post::Post::at(at));
        let is_shut = self.server.shut[at];
        assert!(
            is_shut || !matches!(end, Some(Err(_))),
            "nobody refused {at}"
        );
        let is_on = end == Some(Ok(()));
        let is_kept = is_on && (steps == 0 || self.dice.roll(4) != 0);
        let ear = &mut self.ears[which];
        let fresh = mem::take(&mut ear.fresh);
        if is_kept {
            joined.stay();
            ear.seats[at] = Seat::Held;
            ear.due.posts.extend(fresh);
        } else {
            drop(joined);
            ear.seats[at] = Seat::None;
            self.count.left += fresh.len();
        }
    }

    fn leave(&mut self, which: usize, at: usize) {
        let ear = &mut self.ears[which];
        if let Some(inbox) = &ear.inbox {
            assert_eq!(
                inbox.leave(&common::post::Post::at(at)),
                inbox.end(&common::post::Post::at(at))
            );
            ear.seats[at] = Seat::None;
            ear.stands(at);
        }
    }

    fn publish(&mut self, at: usize, size: usize) {
        self.count.posts += 1;
        let number = self.count.posts;
        if self.server.is_on[at] {
            let name = at;
            let post = common::post::Post { name, number, size };
            self.server.said.push_back(Wire::Post(post));
        }
    }

    fn write(&mut self) {
        use cartel_core::feed::Word;
        while let Some(word) = Word::next(self.hub.borrow_mut()) {
            let at = common::post::Post::place(word.name().text[0]);
            self.server.words.push_back((at, word.is_on));
            word.sent();
        }
    }

    fn server(&mut self) {
        let Some((at, is_on)) = self.server.words.pop_front() else {
            return;
        };
        let denies = if is_on {
            &self.server.denies
        } else {
            &self.server.holds
        };
        let refused = denies[at].then_some(at);
        self.server.refused[at] = refused.is_some();
        self.server.shut[at] = refused.is_some() && (is_on || self.server.shut[at]);
        if refused.is_none() {
            self.server.is_on[at] = is_on;
        }
        self.server.said.push_back(Wire::Told(at, is_on, refused));
    }

    fn client(&mut self, loses: bool) {
        use cartel_core::feed::Said;
        let mut hub = self.hub.borrow_mut();
        match self.server.said.pop_front() {
            None => {}
            Some(Wire::Post(post)) => {
                for ear in &mut self.ears {
                    match ear.seats[post.name] {
                        Seat::None => {}
                        Seat::New => ear.fresh.push((post.number, post.name)),
                        Seat::Held => {
                            ear.due.posts.insert(post.number, post.name);
                        }
                    }
                }
                if post.size > hub.most() {
                    use cartel_core::feed::Post;
                    let (is_glob, name) = Post::name(&post);
                    hub.miss(is_glob, name);
                } else {
                    hub.post(post);
                }
            }
            Some(Wire::Told(at, is_on, None)) if loses && self.dice.roll(50) == 0 => {
                let (is_on, at) = match self.dice.roll(2) {
                    0 => (!is_on, at),
                    _ => (is_on, at ^ 2),
                };
                let name = Some((at % 2 == 1, common::post::NAMES[at].as_bytes()));
                use cartel_core::feed::Unasked;
                let end = hub.told(Said::Done { is_on, name });
                assert_eq!(end, Err(Unasked), "the answer to another word");
                drop(hub);
                self.lose();
            }
            Some(Wire::Told(at, is_on, refused)) => {
                let said = match refused {
                    Some(report) => Said::Refused(report),
                    None => Said::Done {
                        is_on,
                        name: Some((at % 2 == 1, common::post::NAMES[at].as_bytes())),
                    },
                };
                hub.told(said).expect("a word without an answer");
                for ear in self.ears.iter_mut().filter(|_ear| is_on) {
                    if refused.is_some() && ear.seats[at] == Seat::Held {
                        ear.seats[at] = Seat::None;
                        ear.due.refused += 1;
                    }
                    ear.stands(at);
                }
            }
        }
    }

    fn lose(&mut self) {
        self.count.losses += 1;
        self.server.words.clear();
        self.server.said.clear();
        self.server.is_on = [false; 4];
        self.server.refused = [false; 4];
        self.server.shut = [false; 4];
        self.hub.borrow_mut().lost();
        for ear in &mut self.ears {
            let held = |at: &usize| ear.seats[*at] == Seat::Held;
            ear.loss.away = (0..common::post::NAMES.len()).filter(held).collect();
            ear.loss.told.0 += usize::from(!ear.loss.away.is_empty());
            ear.fresh.clear();
        }
    }

    /// one more of what he has to hear, and the bytes that it took
    fn take(&mut self, which: usize) -> ops::ControlFlow<(), usize> {
        use cartel_core::feed::Gap;
        let ear = &mut self.ears[which];
        let Some(inbox) = &ear.inbox else {
            return ops::ControlFlow::Break(());
        };
        let Some(heard) = inbox.take(self.bell.wake(1)) else {
            let (owed, told) = mem::take(&mut ear.loss.told);
            assert_eq!(owed != 0, told != 0, "nobody has told him");
            return ops::ControlFlow::Break(());
        };
        match heard {
            Ok(issue) => {
                let post = &issue.post;
                assert!(post.number > ear.last, "{post:?} after {}", ear.last);
                ear.last = post.number;
                let name = ear.due.posts.remove(&post.number);
                assert_eq!(name, Some(post.name), "{post:?} is not for him");
                let before = ear.due.posts.range(..post.number);
                let skipped = before.filter(|(_, name)| **name == post.name);
                assert!(skipped.count() <= ear.due.missed, "skipped without a word");
                self.count.heard += 1;
                // beside its own bytes each message costs 256
                return ops::ControlFlow::Continue(post.size + 256);
            }
            Err(Gap::Refused(_)) => {
                assert_ne!(ear.due.refused, 0);
                ear.due.refused -= 1;
            }
            Err(Gap::Lost) => {
                ear.loss.told.1 += 1;
                assert!(ear.loss.told.1 <= ear.loss.told.0, "nothing was lost");
            }
            Err(Gap::Missed(count)) => {
                self.count.gaps += 1;
                ear.due.missed += count.get() as usize;
            }
        }
        ops::ControlFlow::Continue(0)
    }

    /// all that he has to hear
    fn drain(&mut self, which: usize) {
        let mut kept = 0;
        while let ops::ControlFlow::Continue(size) = self.take(which) {
            kept += size;
        }
        let most = self.ears[which].most;
        assert!(kept <= most, "{kept} bytes in a room of {most}");
    }

    fn quiet(&mut self) {
        loop {
            self.write();
            if self.server.words.is_empty() && self.server.said.is_empty() {
                break;
            }
            self.server();
            self.client(false);
        }
        for at in 0..common::post::NAMES.len() {
            let wanted = self.ears.iter().any(|ear| ear.seats[at] != Seat::None);
            let is_on = self.server.is_on[at];
            assert!(
                is_on == wanted || self.server.refused[at],
                "the server and we differ on {at}"
            );
            // the box of one who is joining is in his own hands
            let there = self.ears.iter().filter(|ear| ear.seats[at] != Seat::None);
            for inbox in there.filter_map(|ear| ear.inbox.as_ref()) {
                let end = inbox.end(&common::post::Post::at(at));
                assert!(
                    !is_on || end == Some(Ok(())),
                    "{at} stands, and he hears {end:?}"
                );
            }
        }
        for which in 0..self.ears.len() {
            self.drain(which);
            let ear = &mut self.ears[which];
            if ear.inbox.is_some() {
                assert_eq!(ear.due.refused, 0);
                assert_eq!(ear.due.posts.len(), ear.due.missed, "{:?}", ear.due.posts);
                ear.due.posts.clear();
                ear.due.missed = 0;
            }
        }
    }

    fn step(&mut self, loses: bool) {
        let at = self.dice.roll(common::post::NAMES.len());
        let which = self.dice.roll(self.ears.len().max(1));
        let is_free = self.ears.get(which).is_some_and(|ear| ear.inbox.is_some());
        match self.dice.roll(200) {
            0..8 => {
                let most = [2 << 10, 1 << 20][self.dice.roll(2)];
                self.open(most);
            }
            8..12 if is_free => self.ears[which] = Ear::default(),
            12..24 if is_free => {
                let steps = 1 + self.dice.roll(40);
                self.join(which, at, steps, loses);
            }
            24..36 if is_free => self.leave(which, at),
            36..60 => self.write(),
            60..84 => self.server(),
            84..120 => self.client(loses),
            120..160 => {
                let size = [10, 500, 2_000, 2 << 20][self.dice.roll(4)];
                self.publish(at, size);
            }
            160..180 if is_free => drop(self.take(which)),
            180..194 if is_free => self.drain(which),
            194..197 if loses => self.lose(),
            197 if loses => self.server.denies[at] = !self.server.denies[at],
            198 if loses => self.server.holds[at] = !self.server.holds[at],
            _ => {}
        }
    }
}

/// whatever listeners, their server and the wire between them do: who hears what, and who is told that he does not
#[test]
fn model() {
    let (mut heard, mut gaps, mut left) = (0, 0, 0);
    for seed in 1..=100 {
        let mut world = World::new(seed * 0x9e37_79b9);
        for _ in 0..1_000 {
            world.step(seed % 2 == 0);
        }
        world.quiet();
        world.server.denies = [false; 4];
        world.server.holds = [false; 4];
        let last = world.ears.len();
        world.open(1 << 20);
        for at in 0..common::post::NAMES.len() {
            world.join(last, at, 0, false);
            let seat = world.ears[last].seats[at];
            assert!(seat == Seat::Held, "seed {seed}: {at} is asked for in vain");
        }
        world.lose();
        world.quiet();
        for round in 0..3 {
            let first = world.count.posts;
            for at in 0..common::post::NAMES.len() {
                world.publish(at, 10);
            }
            while !world.server.said.is_empty() {
                world.client(false);
            }
            for which in 0..world.ears.len() {
                for at in 0..common::post::NAMES.len() {
                    if world.ears[which].seats[at] == Seat::Held {
                        assert!(world.take(which).is_continue(), "seed {seed} round {round}");
                        assert_eq!(world.ears[which].last, first + at + 1);
                    }
                }
                assert!(world.take(which).is_break());
            }
        }
        heard += world.count.heard;
        gaps += world.count.gaps;
        left += world.count.left;
        world.ears.clear();
        world.quiet();
        assert!(world.hub.borrow().is_empty() && world.server.is_on == [false; 4]);
        assert_eq!(world.hub.borrow().most(), 0);
    }
    assert!(heard > 5_000 && gaps > 500, "{heard} heard, {gaps} gaps");
    assert!(left > 100, "{left} came for joins that were given up");
}
