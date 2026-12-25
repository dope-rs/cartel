use crate::common::post::{self, link};
use dope::timer;
use dope_test::play;
use std::{cell, collections, mem};

/// a PostgreSQL that does all that one may do, and knows what it has kept
pub struct World {
    pub net: play::Net,
    dice: cell::RefCell<dope_test::Dice>,
    /// what happens to these numbers once and nothing else, by chance if there is no plan
    pub(super) plan: cell::RefCell<Option<collections::BTreeMap<u64, post::Act>>>,
    /// how often each number is kept
    kept: cell::RefCell<collections::BTreeMap<u64, usize>>,
    /// the numbers whose asker does not wait any more
    left: cell::RefCell<collections::BTreeSet<u64>>,
    pub door: cell::RefCell<post::Door>,
    /// who was stopped while others waited for him, and who was not
    pub stopped: cell::RefCell<[usize; 2]>,
    pub log: cell::RefCell<Vec<String>>,
}

impl World {
    /// the answer of a read may have so many bytes
    pub const MOST: usize = 200_000;
    /// from this number on an answer is too long even for a write
    const HUGE: u64 = 900_000;

    pub fn new(seed: u64) -> Self {
        Self {
            net: play::Net::new(),
            dice: cell::RefCell::new(dope_test::Dice(seed * 0x9e37_79b9)),
            plan: cell::RefCell::default(),
            kept: cell::RefCell::default(),
            left: cell::RefCell::default(),
            door: cell::RefCell::default(),
            stopped: cell::RefCell::default(),
            log: cell::RefCell::default(),
        }
    }

    /// from now on nothing happens but this
    pub fn plan(&self, plan: collections::BTreeMap<u64, post::Act>) {
        self.plan.replace(Some(plan));
    }

    pub fn roll(&self, count: usize) -> usize {
        self.dice.borrow_mut().roll(count)
    }

    /// by chance, once in so many times
    pub(super) fn is_hit(&self, times: usize) -> bool {
        self.plan.borrow().is_none() && self.roll(times) == 0
    }

    pub fn kept(&self, id: u64) -> usize {
        self.kept.borrow().get(&id).copied().unwrap_or(0)
    }

    fn keep(&self, id: u64) {
        *self.kept.borrow_mut().entry(id).or_default() += 1;
    }

    pub fn leaves(&self, id: u64) {
        self.left.borrow_mut().insert(id);
    }

    /// what a statement gives for this number, a write as many as it writes
    pub fn rows(id: u64) -> Vec<String> {
        use pg::defaults::WRITTEN;
        // a row takes 11 bytes beside its text, and an answer over 8 KB does not wait for a Sync
        let (count, size) = match (id % 64, id % 8) {
            _ if id >= Self::HUGE => (1, WRITTEN as usize),
            (3, _) => (1, Self::MOST - 11),
            (4, _) => (1, Self::MOST - 10),
            (6, _) => (700, 290),
            (_, 1) => (0, 0),
            (_, 2) => (2, 0),
            (_, 5) => (40, 0),
            (_, 6) => (30, 300),
            (_, 7) => (1, 300),
            _ => (1, 0),
        };
        let row = |at| {
            // the text has the look of messages, wherever one cuts it
            const LOOK: &str = "Z\0\0\0\x05ID\0\0\0\x0a\0\x01C\0\0\0\x06x\0";
            let mut own = format!("{id}.{at}");
            while own.len() < size {
                let left = size - own.len();
                own += &LOOK[..left.min(LOOK.len())];
            }
            own
        };
        (0..count).map(row).collect()
    }

    /// what happens to a statement, before it is worked at or behind that
    pub(super) fn act(&self, id: u64, is_done: bool) -> post::Act {
        if let Some(plan) = &mut *self.plan.borrow_mut() {
            return plan.remove(&id).unwrap_or(post::Act::Well);
        }
        match self.roll(150) {
            0..5 if !is_done => post::Act::Busy([Some(30), Some(300), None][self.roll(3)]),
            5..14 => post::Act::Refuse(["0A000", "57014", "22012", "57P01"][self.roll(4)]),
            14 | 15 => post::Act::Stale,
            _ => post::Act::Well,
        }
    }

    fn begin(&self, line: &mut link::Link, now: timer::Tick) {
        let work = &mut line.work;
        let (name, id) = &work.bound;
        let id = *id;
        let Some(name) = name.strip_prefix("Ask.") else {
            // the time of a lock, or the proof of `Ask.sure`
            let is_sure = self.plan.borrow().is_some() || self.roll(2) == 0;
            let row = if !name.is_empty() && is_sure {
                b"\0\x01\xff\xff\xff\xff".as_slice()
            } else {
                b"\0\x01\0\0\0\x01x"
            };
            line.say(b'D', row);
            return line.say(b'C', b"SELECT 1\0");
        };
        let is_write = matches!(name, "put" | "look" | "sure");
        assert!(
            work.group.iter().all(|one| !one.1 && !is_write),
            "{id} stands in the Sync of a write"
        );
        work.group.push((id, is_write));
        if line.work.is_failed {
            return line.refuse("25P02", &id.to_string(), "x");
        }
        if line.work.pace == link::Pace::Struck {
            return line.refuse("57014", "struck", "x");
        }
        match self.act(id, false) {
            post::Act::Busy(ms) => {
                use dope::timer::Span;
                let until = ms.map(|ms| now.after(Span::ms(ms)));
                line.work.pace = link::Pace::Busy(until);
            }
            post::Act::Last { is_pooler: false } => line.last("RProcessInterrupts\0"),
            post::Act::Last { is_pooler: true } => line.last(""),
            post::Act::Rest => {
                line.is_last = true;
                self.finish(line, post::Act::Well);
            }
            act => self.finish(line, act),
        }
    }

    pub(super) fn finish(&self, line: &mut link::Link, act: post::Act) {
        let (name, id) = line.work.bound.clone();
        line.work.pace = link::Pace::Free;
        let rows = Self::rows(id);
        let size = rows.iter().map(|text| 11 + text.len()).sum::<usize>();
        let is_well = !matches!(act, post::Act::Refuse(_) | post::Act::Stale);
        let shown = match name.as_str() {
            "Ask.put" => 0,
            // rows that fill the answer leave no room for a refusal, and are told as too long
            _ if !is_well && size > Self::MOST - 100 => 0,
            _ if !is_well => self.roll(rows.len() + 1),
            _ => rows.len(),
        };
        for text in &rows[..shown] {
            if self.is_hit(30) {
                let (tag, body) = [
                    (b'N', b"SNOTICE\0C00000\0Mx\0\0".as_slice()),
                    (b'S', b"a\0b\0"),
                    (b'A', b"\0\0\0\x01a\0b\0"),
                ][self.roll(3)];
                line.say(tag, body);
            }
            let size = text.len() as u32;
            let row = [b"\0\x01", &size.to_be_bytes()[..], text.as_bytes()];
            line.say(b'D', &row.concat());
        }
        match act {
            post::Act::Refuse(code) => line.refuse(code, &id.to_string(), "x"),
            post::Act::Stale => line.refuse("0A000", "stale", "RevalidateCachedQuery"),
            _ => {
                let word = format!("DELETE {}\0", rows.len());
                line.say(b'C', word.as_bytes());
            }
        }
        let said = line.output.len() + line.held.len();
        match act {
            post::Act::Cut(more) => line.end = Some((said + more, link::End::Closed)),
            post::Act::Hush => line.end = Some((0, link::End::Silent)),
            _ => {}
        }
    }

    fn sync(&self, line: &mut link::Link) {
        let work = &mut line.work;
        let group = mem::take(&mut work.group);
        let is_fine = !mem::take(&mut work.is_deaf);
        let mut writes = group.iter().filter(|one| one.1).map(|one| one.0);
        if let Some(level) = work.open.last_mut() {
            level.extend(writes);
        } else if is_fine && let Some(id) = writes.next() {
            if self.is_hit(20) {
                let body = format!("SERROR\0C23505\0M{id}\0\0");
                line.say(b'E', body.as_bytes());
            } else {
                self.keep(id);
            }
        }
        line.ready();
        if line.is_last || self.is_hit(300) {
            line.last("RProcessInterrupts\0");
        }
    }

    /// a statement in the simple form, or two of them
    fn word(&self, line: &mut link::Link, text: &str) {
        let work = &mut line.work;
        let mut told = Vec::new();
        for text in text.split("; ") {
            let (verb, depth) = match text.rsplit_once(" s") {
                Some((verb, depth)) => (verb, depth.parse().expect("a number")),
                None => (text, 0),
            };
            told.push(match verb {
                "BEGIN" => {
                    assert!(work.open.is_empty(), "a transaction in another");
                    work.open.push(Vec::new());
                    work.bound = Default::default();
                    Ok("BEGIN")
                }
                // no server does so, but none is trusted to do as he is told
                "ROLLBACK" if !work.open.is_empty() && self.is_hit(40) => Err("XX000"),
                "COMMIT" | "ROLLBACK" => {
                    let written = mem::take(&mut work.open).concat();
                    work.group.clear();
                    if mem::take(&mut work.is_failed) || verb == "ROLLBACK" {
                        Ok("ROLLBACK")
                    } else if self.is_hit(20) {
                        Err("23505")
                    } else {
                        written.into_iter().for_each(|id| self.keep(id));
                        Ok(verb)
                    }
                }
                _ if verb.starts_with("LISTEN ") => Ok("LISTEN"),
                "SAVEPOINT" if work.is_failed => Err("25P02"),
                "SAVEPOINT" => {
                    assert_eq!(depth, work.open.len(), "a savepoint out of its turn");
                    work.open.push(Vec::new());
                    Ok("SAVEPOINT")
                }
                _ => {
                    assert!(
                        depth != 0 && depth < work.open.len(),
                        "nobody has made this: {text}"
                    );
                    let written = work.open.split_off(depth).concat();
                    if verb == "ROLLBACK TO SAVEPOINT" {
                        work.open.push(Vec::new());
                        work.is_failed = false;
                        Ok("ROLLBACK")
                    } else if work.is_failed {
                        work.open.push(written);
                        Err("25P02")
                    } else {
                        work.open[depth - 1].extend(written);
                        Ok("RELEASE")
                    }
                }
            });
            if let Some(Err(_)) = told.last() {
                work.is_failed = !work.open.is_empty();
                break;
            }
        }
        for one in told {
            match one {
                Ok(word) => line.say(b'C', format!("{word}\0").as_bytes()),
                Err(code) => line.say(b'E', format!("SERROR\0C{code}\0Mword\0\0").as_bytes()),
            }
        }
        line.ready();
    }

    pub(super) fn hear(&self, line: &mut link::Link, message: (u8, Vec<u8>), now: timer::Tick) {
        if message.0 == 0 || !self.is_hit(400) {
            return self.serve(line, message, now);
        }
        if self.roll(3) != 0 {
            return line.last("RProcessInterrupts\0");
        }
        // a pooler names no routine, and what was asked may have been done
        let said = line.output.len();
        self.serve(line, message, now);
        line.held.clear();
        line.output.truncate(said);
        line.last("");
    }

    fn serve(&self, line: &mut link::Link, (tag, body): (u8, Vec<u8>), now: timer::Tick) {
        let words = body.splitn(3, |&b| b == 0).collect::<Vec<_>>();
        let word = |at: usize| str::from_utf8(words[at]).expect("a word");
        match tag {
            // a cancel, and it is done before its connection is closed
            0 if body.len() == 12 => {
                let key = body[4..].try_into().expect("a key");
                line.work.bound = ("cancel".into(), u64::from_be_bytes(key));
                line.end = Some((0, link::End::Closed));
            }
            0 => {
                let key = self.dice.borrow_mut().word();
                line.work.key = Some(key);
                let door = match self.door.take() {
                    post::Door::Open if self.is_hit(20) => post::Door::Full,
                    post::Door::Open if self.is_hit(20) => post::Door::Keyless,
                    door => door,
                };
                match door {
                    post::Door::Full => return line.last("RInitPostgres\0"),
                    post::Door::Hello(bytes) => return line.only(&bytes),
                    _ => {}
                }
                line.say(b'R', &[0; 4]);
                line.say(b'S', b"server_version\x0018\0");
                if door != post::Door::Keyless {
                    line.say(b'K', &key.to_be_bytes());
                }
                line.ready();
                // the others are for what comes behind
                if !matches!(door, post::Door::Open | post::Door::Keyless) {
                    self.door.replace(door);
                }
            }
            _ if tag != b'S' && line.work.is_deaf => {}
            b'S' => self.sync(line),
            b'H' => line.flush(),
            b'Q' => match self.door.take() {
                post::Door::Listen(bytes) if bytes.is_empty() => {}
                post::Door::Listen(bytes) => line.only(&bytes),
                _ => self.word(line, word(0)),
            },
            b'P' if word(0) == "Ask.read" && *self.door.borrow() != post::Door::Open => {
                match self.door.take() {
                    post::Door::Wrong(code, times) => {
                        line.refuse(code, "unknown", "x");
                        if times > 1 {
                            self.door.replace(post::Door::Wrong(code, times - 1));
                        }
                    }
                    post::Door::Parse(bytes) => {
                        line.held.extend(bytes);
                        // and for its Describe
                        line.queue.pop_front();
                    }
                    _ => {}
                }
            }
            b'P' if word(0).starts_with("Ask.") && self.is_hit(100) => {
                let code = ["55P03", "42883"][self.roll(2)];
                line.refuse(code, "unknown", "x");
            }
            b'P' => {
                line.work.types = words[2].to_vec();
                line.say(b'1', b"");
            }
            b'D' => {
                let types = mem::take(&mut line.work.types);
                line.say(b't', &types);
                if word(0) == "SAsk.put" {
                    return line.say(b'n', b"");
                }
                let column = b"\0\x01x\0\0\0\0\0\0\0\0\0\0\x19\xff\xff\xff\xff\xff\xff\0\0";
                line.say(b'T', column);
            }
            b'B' => {
                let (name, id) = link::Link::bound(&body);
                let (last, is_open) = (line.work.bound.1, !line.work.open.is_empty());
                assert!(
                    !is_open || last == 0 || last / 1000 == id / 1000,
                    "{id} stands in the transaction of {last}"
                );
                line.work.bound = (name, id);
                if let Some(plan) = &mut *self.plan.borrow_mut()
                    && let Some(post::Act::Say(bytes)) = plan.get(&line.work.bound.1)
                {
                    return line.only(bytes);
                }
                line.say(b'2', b"");
            }
            b'E' => self.begin(line, now),
            tag => {
                assert_eq!(tag, b'C', "a message of a client");
                line.say(b'3', b"");
            }
        }
    }

    /// a cancel comes, for a statement that is under way or was
    pub(super) fn stop(&self, line: &mut link::Link) {
        match line.work.pace {
            link::Pace::Busy(_) if line.end.is_none() => {
                let left = self.left.borrow();
                let mut group = line.work.group.iter();
                let is_left = group.any(|one| left.contains(&one.0));
                self.stopped.borrow_mut()[usize::from(is_left)] += 1;
                line.refuse("57014", "struck", "x");
            }
            link::Pace::Free if !line.input.is_empty() => line.work.pace = link::Pace::Struck,
            _ => {}
        }
    }
}
