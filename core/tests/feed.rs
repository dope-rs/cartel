use cartel_core::feed;
use dope::wake;
use dope_fiber::{ask, time};
use dope_manifold::desk;
use std::{cell, collections, mem, num, ops, rc};

const NAMES: [&str; 4] = ["a", "b", "c", "d"];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Post {
    name: usize,
    number: usize,
    size: usize,
}

#[derive(Debug, Eq, PartialEq)]
enum Error {
    Miss(desk::Miss),
    Full(ask::Full),
    Late(time::Elapsed),
    Gap(feed::Gap<usize>),
}

impl From<desk::Miss> for Error {
    fn from(miss: desk::Miss) -> Self {
        Self::Miss(miss)
    }
}

impl From<ask::Full> for Error {
    fn from(full: ask::Full) -> Self {
        Self::Full(full)
    }
}

impl From<time::Elapsed> for Error {
    fn from(late: time::Elapsed) -> Self {
        Self::Late(late)
    }
}

impl From<feed::Gap<usize>> for Error {
    fn from(gap: feed::Gap<usize>) -> Self {
        Self::Gap(gap)
    }
}

impl feed::Post for Post {
    type Login = ();
    type Fault = desk::Miss;
    type Report = usize;
    type Error = Error;
    type Text = [u8];
    type View<'l> = Self;
    type Owned = Self;
    const RETRY: desk::Retry = {
        use dope::timer::Span;
        desk::Retry::new(Span::ms(100), Span::ms(1_000))
    };

    fn name(&self) -> (bool, &[u8]) {
        (self.name % 2 == 1, NAMES[self.name].as_bytes())
    }

    fn size(&self) -> usize {
        self.size
    }

    fn view(&self) -> Self {
        *self
    }

    fn to_owned(view: Self) -> Self {
        view
    }
}

fn name(at: usize) -> feed::Name<[u8]> {
    let text = NAMES[at].as_bytes();
    if at % 2 == 1 {
        feed::Name::pattern(text)
    } else {
        feed::Name::channel(text)
    }
}

enum Wire {
    Told(usize, bool, Option<usize>),
    Post(Post),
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
    inbox: Option<feed::Inbox<Post>>,
    seats: [Seat; 4],
    owed: collections::BTreeMap<usize, usize>,
    fresh: Vec<(usize, usize)>,
    loss: Loss,
    last: usize,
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
    hub: rc::Rc<cell::RefCell<feed::Hub<Post>>>,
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
}

#[derive(Default)]
struct Count {
    posts: usize,
    losses: usize,
    heard: usize,
    gaps: usize,
    left: usize,
}

fn number(
    heard: Result<rc::Rc<feed::Issue<Post>>, feed::Gap<usize>>,
) -> Result<usize, feed::Gap<usize>> {
    heard.map(|issue| issue.post.number)
}

impl World {
    fn hear(&self, which: usize) -> Option<Result<usize, feed::Gap<usize>>> {
        let inbox = self.ears[which].inbox.as_ref().expect("open");
        inbox.take(self.bell.wake(1)).map(number)
    }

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
        inbox: &feed::Inbox<Post>,
        which: usize,
        at: usize,
        steps: usize,
        loses: bool,
    ) {
        let joined = inbox.join(&name(at)).expect("room");
        let is_new = self.ears[which].seats[at] == Seat::None;
        assert_eq!(joined.end, inbox.end(&name(at)));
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
        let is_on = matches!(inbox.end(&name(at)), Some(Ok(())));
        let is_kept = is_on && (steps == 0 || self.dice.roll(4) != 0);
        let ear = &mut self.ears[which];
        let fresh = mem::take(&mut ear.fresh);
        if is_kept {
            joined.stay();
            ear.seats[at] = Seat::Held;
            ear.owed.extend(fresh);
        } else {
            drop(joined);
            ear.seats[at] = Seat::None;
            self.count.left += fresh.len();
        }
    }

    fn leave(&mut self, which: usize, at: usize) {
        let ear = &mut self.ears[which];
        if let Some(inbox) = &ear.inbox {
            assert_eq!(inbox.leave(&name(at)), inbox.end(&name(at)));
            ear.seats[at] = Seat::None;
            ear.stands(at);
        }
    }

    fn publish(&mut self, at: usize, size: usize) {
        self.count.posts += 1;
        let number = self.count.posts;
        if self.server.is_on[at] {
            let name = at;
            let post = Post { name, number, size };
            self.server.said.push_back(Wire::Post(post));
        }
    }

    fn write(&mut self) {
        while let Some(word) = feed::Word::next(self.hub.borrow_mut()) {
            let mut names = NAMES.iter();
            let at = names.position(|text| *text.as_bytes() == *word.name().text);
            let at = at.expect("a name of ours");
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
        if refused.is_none() {
            self.server.is_on[at] = is_on;
        }
        self.server.said.push_back(Wire::Told(at, is_on, refused));
    }

    fn client(&mut self) {
        let mut hub = self.hub.borrow_mut();
        match self.server.said.pop_front() {
            None => {}
            Some(Wire::Post(post)) => {
                for ear in &mut self.ears {
                    match ear.seats[post.name] {
                        Seat::None => {}
                        Seat::New => ear.fresh.push((post.number, post.name)),
                        Seat::Held => {
                            ear.owed.insert(post.number, post.name);
                        }
                    }
                }
                if post.size > hub.most() {
                    let (is_glob, name) = feed::Post::name(&post);
                    hub.miss(is_glob, name);
                } else {
                    hub.post(post);
                }
            }
            Some(Wire::Told(at, is_on, refused)) => {
                let said = match refused {
                    Some(report) => feed::Said::Refused(report),
                    None => feed::Said::Done {
                        is_on,
                        name: Some((at % 2 == 1, NAMES[at].as_bytes())),
                    },
                };
                hub.told(said).expect("a word without an answer");
                for ear in self.ears.iter_mut().filter(|_ear| is_on) {
                    if refused.is_some() && ear.seats[at] == Seat::Held {
                        ear.seats[at] = Seat::None;
                        ear.refused += 1;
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
        self.hub.borrow_mut().lost();
        for ear in &mut self.ears {
            let held = |at: &usize| ear.seats[*at] == Seat::Held;
            ear.loss.away = (0..NAMES.len()).filter(held).collect();
            ear.loss.told.0 += usize::from(!ear.loss.away.is_empty());
            ear.fresh.clear();
        }
    }

    fn take(&mut self, which: usize) -> ops::ControlFlow<()> {
        let ear = &mut self.ears[which];
        let wake = self.bell.wake(1);
        let Some(inbox) = &ear.inbox else {
            return ops::ControlFlow::Break(());
        };
        let Some(heard) = inbox.take(wake) else {
            let (owed, told) = mem::take(&mut ear.loss.told);
            assert_eq!(owed != 0, told != 0, "nobody has told him");
            return ops::ControlFlow::Break(());
        };
        match heard {
            Ok(issue) => {
                let post = &issue.post;
                assert!(post.number > ear.last, "{post:?} after {}", ear.last);
                ear.last = post.number;
                let name = ear.owed.remove(&post.number);
                assert_eq!(name, Some(post.name), "{post:?} is not for him");
                let before = ear.owed.range(..post.number);
                let skipped = before.filter(|(_, name)| **name == post.name);
                assert!(skipped.count() <= ear.missed, "skipped without a word");
                self.count.heard += 1;
            }
            Err(feed::Gap::Refused(_)) => {
                assert_ne!(ear.refused, 0);
                ear.refused -= 1;
            }
            Err(feed::Gap::Lost) => {
                ear.loss.told.1 += 1;
                assert!(ear.loss.told.1 <= ear.loss.told.0, "nothing was lost");
            }
            Err(feed::Gap::Missed(count)) => {
                self.count.gaps += 1;
                ear.missed += count.get() as usize;
            }
        }
        ops::ControlFlow::Continue(())
    }

    fn quiet(&mut self) {
        loop {
            self.write();
            if self.server.words.is_empty() && self.server.said.is_empty() {
                break;
            }
            self.server();
            self.client();
        }
        for at in 0..NAMES.len() {
            let wanted = self.ears.iter().any(|ear| ear.seats[at] != Seat::None);
            let is_on = self.server.is_on[at];
            assert!(
                is_on == wanted || self.server.refused[at],
                "the server and we differ on {at}"
            );
        }
        for which in 0..self.ears.len() {
            while self.take(which).is_continue() {}
            let ear = &mut self.ears[which];
            if ear.inbox.is_some() {
                assert_eq!(ear.refused, 0);
                assert_eq!(ear.owed.len(), ear.missed, "{:?}", ear.owed);
                ear.owed.clear();
                ear.missed = 0;
            }
        }
    }

    fn step(&mut self, loses: bool) {
        let at = self.dice.roll(NAMES.len());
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
            24..30 if is_free => self.leave(which, at),
            30..60 => self.write(),
            60..84 => self.server(),
            84..120 => self.client(),
            120..160 => {
                let size = [10, 500, 2_000, 2 << 20][self.dice.roll(4)];
                self.publish(at, size);
            }
            160..196 if is_free => {
                let _ = self.take(which);
            }
            196 if loses => self.lose(),
            197 if loses => self.server.denies[at] = !self.server.denies[at],
            198 if loses => self.server.holds[at] = !self.server.holds[at],
            _ => {}
        }
    }
}

#[test]
fn model() {
    let (mut heard, mut gaps, mut left) = (0, 0, 0);
    for seed in 1..=400 {
        let mut world = World::new(seed * 0x9e37_79b9);
        for _ in 0..1_000 {
            world.step(seed % 2 == 0);
        }
        world.quiet();
        world.server.denies = [false; 4];
        world.server.holds = [false; 4];
        world.lose();
        world.quiet();
        for round in 0..3 {
            let first = world.count.posts;
            for at in 0..NAMES.len() {
                world.publish(at, 10);
            }
            while !world.server.said.is_empty() {
                world.client();
            }
            for which in 0..world.ears.len() {
                for at in 0..NAMES.len() {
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
    assert!(heard > 10_000 && gaps > 1_000, "{heard} heard, {gaps} gaps");
    assert!(left > 100, "{left} came for joins that were given up");
}

#[test]
fn slow() {
    let mut world = World::new(1);
    world.open(3 << 10);
    world.open(1 << 20);
    for which in 0..2 {
        world.join(which, 0, 0, false);
    }
    for _ in 0..10 {
        world.publish(0, 100);
        world.client();
    }
    let missed = num::NonZeroU64::new(2).expect("two");
    assert_eq!(world.hear(0), Some(Err(feed::Gap::Missed(missed))));
    for number in 3..=10 {
        assert_eq!(world.hear(0), Some(Ok(number)));
    }
    assert_eq!(world.hear(0), None);
    for number in 1..=10 {
        assert_eq!(world.hear(1), Some(Ok(number)));
    }
    assert_eq!(world.hear(1), None);
}

#[test]
fn asleep() {
    let mut world = World::new(1);
    world.open(1 << 20);
    world.join(0, 0, 0, false);
    for _ in 0..1_000 {
        world.publish(0, 2 << 20);
        world.client();
        world.lose();
        while !world.server.is_on[0] {
            world.write();
            world.server();
            world.client();
        }
    }
    assert_eq!(world.hear(0), Some(Err(feed::Gap::Lost)));
    let missed = num::NonZeroU64::new(1_000).expect("some");
    assert_eq!(world.hear(0), Some(Err(feed::Gap::Missed(missed))));
    assert_eq!(world.hear(0), None, "one gap, told once");
}

#[test]
fn refused() {
    let mut world = World::new(1);
    world.open(1 << 20);
    world.join(0, 0, 0, false);
    world.server.holds[0] = true;
    world.leave(0, 0);
    world.quiet();
    let inbox = world.ears[0].inbox.as_ref().expect("open");
    assert_eq!(inbox.end(&name(0)), Some(Err(0)), "it goes on and says so");
    world.join(0, 0, 0, false);
    world.publish(0, 10);
    world.quiet();
    assert_eq!(world.count.heard, 1);
}

#[test]
fn other() {
    let mut world = World::new(1);
    world.open(1 << 20);
    for (is_on, said) in [(true, "b"), (false, "a")] {
        use cartel_core::feed::Unasked;
        let inbox = world.ears[0].inbox.as_ref().expect("open");
        let joined = inbox.join(&name(0)).expect("room");
        let word = feed::Word::next(world.hub.borrow_mut());
        word.expect("a name to ask for").sent();
        let mut hub = world.hub.borrow_mut();
        let name = Some((false, said.as_bytes()));
        let end = hub.told(feed::Said::Done { is_on, name });
        assert_eq!(end, Err(Unasked), "the answer to another word");
        hub.lost();
        drop(hub);
        drop(joined);
    }
}

#[test]
fn lost() {
    let mut world = World::new(1);
    let gap = || Some(Err(feed::Gap::Lost));
    for which in 0..2 {
        world.open(1 << 20);
        world.join(which, 0, 0, false);
    }
    world.lose();
    for which in 0..2 {
        assert_eq!(world.hear(which), gap());
        assert_eq!(world.hear(which), None, "told once");
    }
    world.write();
    world.server();
    world.client();
    for which in 0..2 {
        assert_eq!(
            world.hear(which),
            gap(),
            "what came before the server's yes"
        );
        assert_eq!(world.hear(which), None);
    }
    world.publish(0, 10);
    world.client();
    for which in 0..2 {
        assert_eq!(world.hear(which), Some(Ok(1)));
    }
}

#[test]
fn denied() {
    let mut world = World::new(1);
    world.open(1 << 20);
    for at in [0, 2] {
        world.join(0, at, 0, false);
    }
    world.server.denies[2] = true;
    world.lose();
    assert_eq!(world.hear(0), Some(Err(feed::Gap::Lost)));
    assert_eq!(world.hear(0), None, "told once");
    world.write();
    for _ in 0..2 {
        world.server();
        world.client();
    }
    assert_eq!(world.hear(0), Some(Err(feed::Gap::Refused(2))));
    let again = "all that he still has stands again";
    assert_eq!(world.hear(0), Some(Err(feed::Gap::Lost)), "{again}");
    assert_eq!(world.hear(0), None);
}
