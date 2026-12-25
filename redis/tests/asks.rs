//! many ask on one lane, and each hears the answer to his own question, whatever the server does

use dope::timer;
use dope_test::play;
use std::{cell, collections, pin, task};

pub mod common;

const SCRIPT: redis::Script = redis::Script::new("return redis.call('INCR', KEYS[1])");

/// what is asked, under a number of its own that the server answers with
#[derive(Clone, Copy, Debug, PartialEq)]
enum What {
    Get,
    Take,
    Incr,
    Big,
    Eval,
    Both,
    Keep,
    Move,
}

impl What {
    const ALL: [Self; 8] = [
        Self::Get,
        Self::Take,
        Self::Incr,
        Self::Big,
        Self::Eval,
        Self::Both,
        Self::Keep,
        Self::Move,
    ];

    /// the names by which a write is told that may have run, none for a read
    const fn names(self) -> &'static [&'static str] {
        match self {
            Self::Get | Self::Move => &[],
            Self::Take => &["GETDEL"],
            Self::Incr => &["INCR"],
            Self::Big => &["SET"],
            Self::Eval => &["EVALSHA", "EVAL"],
            Self::Both | Self::Keep => &["MULTI"],
        }
    }

    #[dope_fiber::fiber]
    async fn ask(
        self,
        db: redis::Database,
        id: u64,
        limit: timer::Span,
    ) -> Result<Option<u64>, redis::Error> {
        use redis::command::incr;
        match self {
            Self::Get => {
                // a number has room in it, the long text does not
                let small = db.most(128);
                small.get(id).timeout(limit).await.map(Some)
            }
            Self::Take => {
                // what a write has done is told, however little its asker allows
                let small = db.most(128);
                let text: Vec<u8> = small.getdel(id).timeout(limit).await?;
                assert_eq!(text, [b'x'; 200]);
                Ok(Some(id))
            }
            Self::Incr => {
                let n = db.incr(id).timeout(limit).await?;
                Ok(Some(n.cast_unsigned()))
            }
            Self::Big => {
                let big = vec![b'x'; 100_000];
                db.set(id, &big).timeout(limit).await?;
                Ok(Some(id))
            }
            Self::Eval => {
                let next = db.eval(&SCRIPT, [id], ());
                next.timeout(limit).await.map(Some)
            }
            Self::Both => {
                use redis::command::get;
                let both = db.multi((get::<u64>(id), incr(id)));
                let (n, next) = both.timeout(limit).await?;
                assert_eq!(n, next.cast_unsigned());
                Ok(Some(n))
            }
            Self::Keep => {
                let held = db.connection().timeout(limit).await?;
                held.watch(&[id]).timeout(limit).await?;
                let n: u64 = held.get(id).timeout(limit).await?;
                assert_eq!(n, id);
                let end = held.multi((incr(id),)).timeout(limit).await?;
                Ok(end.map(|(n,)| n.cast_unsigned()))
            }
            Self::Move => {
                let held = db.connection().timeout(limit).await?;
                held.select(id.cast_signed()).timeout(limit).await?;
                held.get(id).timeout(limit).await.map(Some)
            }
        }
    }
}

/// what stands on one connection
#[derive(Default)]
struct Line {
    input: Vec<u8>,
    output: Vec<u8>,
    /// the commands behind MULTI, and whether one of them was refused
    queued: Option<(Vec<Vec<Vec<u8>>>, bool)>,
    /// he alone may ask here, for he watches a key or stands in another database
    owner: Option<u64>,
    /// so many bytes more, and so it ends
    left: Option<(usize, End)>,
}

/// how a connection ends that nobody has closed
#[derive(Clone, Copy, PartialEq)]
enum End {
    Closed,
    Silent,
    /// it says what is no reply
    Broken,
}

/// a Redis that does all that one may do
struct World {
    dice: cell::RefCell<dope_test::Dice>,
    count: cell::Cell<u64>,
    /// how often each number was executed
    ran: cell::RefCell<collections::BTreeMap<u64, usize>>,
    /// the numbers of which it was said that nothing was done
    never: cell::RefCell<Vec<u64>>,
    ends: cell::RefCell<collections::BTreeMap<&'static str, usize>>,
}

/// a whole command, and how long it is
fn command(bytes: &[u8]) -> Option<(Vec<Vec<u8>>, usize)> {
    fn number(bytes: &[u8]) -> Option<(usize, &[u8])> {
        let at = bytes.windows(2).position(|two| two == b"\r\n")?;
        let text = str::from_utf8(&bytes[1..at]).ok()?;
        Some((text.parse().ok()?, &bytes[at + 2..]))
    }
    let (count, mut rest) = number(bytes)?;
    let mut words = Vec::new();
    for _ in 0..count {
        let (size, tail) = number(rest)?;
        words.push(tail.get(..size)?.to_vec());
        rest = tail.get(size + 2..)?;
    }
    Some((words, bytes.len() - rest.len()))
}

impl World {
    fn roll(&self, count: usize) -> usize {
        self.dice.borrow_mut().roll(count)
    }

    fn run(&self, id: u64) {
        *self.ran.borrow_mut().entry(id).or_default() += 1;
    }

    /// a number in one of the forms that Redis has for it
    fn number(&self, id: u64) -> Vec<u8> {
        let size = id.to_string().len();
        let text = match self.roll(5) {
            0 => format!(":{id}\r\n"),
            1 => format!("+{id}\r\n"),
            2 => format!("({id}\r\n"),
            3 => format!("|1\r\n+k\r\n*2\r\n:0\r\n_\r\n${size}\r\n{id}\r\n"),
            _ => format!("${size}\r\n{id}\r\n"),
        };
        text.into()
    }

    /// what one command comes to, `IN` a transaction it can only meet a key of another type
    fn execute<const IN: bool>(&self, words: &[Vec<u8>]) -> Vec<u8> {
        let name = String::from_utf8_lossy(&words[0]).to_uppercase();
        let at = if name.starts_with("EVAL") { 3 } else { 1 };
        let text = String::from_utf8_lossy(&words[at]);
        let id: u64 = text.parse().expect("a number");
        if name == "EVALSHA" && self.roll(2) == 0 {
            return b"-NOSCRIPT No matching script\r\n".into();
        }
        if name == "EVAL" && self.roll(16) == 0 {
            return format!("-NOSCRIPT again {id}\r\n").into();
        }
        if self.roll(8) == 0 {
            let code = match self.roll(4) {
                _ if IN => "WRONGTYPE no",
                0 => "NOSCRIPTS no",
                1 => "READONLY",
                2 => "LOADING",
                _ => "NOPERM no",
            };
            return format!("-{code} {id}\r\n").into();
        }
        if name != "GET" {
            self.run(id);
        }
        if name == "GETDEL" || !IN && name == "GET" && self.roll(16) == 0 {
            return format!("$200\r\n{}\r\n", "x".repeat(200)).into();
        }
        if name == "SET" {
            return b"+OK\r\n".into();
        }
        self.number(id)
    }

    fn answer(&self, line: &mut Line, words: &[Vec<u8>]) -> Vec<u8> {
        let name = String::from_utf8_lossy(&words[0]).to_uppercase();
        let id = words
            .iter()
            .skip(1)
            .find_map(|word| str::from_utf8(word).ok()?.parse().ok());
        if let (Some(owner), Some(id)) = (line.owner, id) {
            assert_eq!(owner, id, "a stranger on the connection of {owner}: {name}");
        }
        match (name.as_str(), &mut line.queued) {
            ("HELLO", _) => common::Peer::MET.into(),
            ("PING", _) => b"+PONG\r\n".into(),
            ("SELECT" | "WATCH", _) => {
                line.owner = id;
                b"+OK\r\n".into()
            }
            ("UNWATCH", _) => {
                line.owner = None;
                b"+OK\r\n".into()
            }
            ("MULTI", queued) if self.roll(12) != 0 => {
                *queued = Some((Vec::new(), false));
                b"+OK\r\n".into()
            }
            ("MULTI", _) => b"-NOPERM multi\r\n".into(),
            ("EXEC", queued) => match queued.take() {
                None => b"-ERR EXEC without MULTI\r\n".into(),
                Some((_, true)) => {
                    line.owner = None;
                    b"-EXECABORT Transaction discarded\r\n".into()
                }
                Some((calls, false)) => {
                    if line.owner.take().is_some() && self.roll(4) == 0 {
                        return b"_\r\n".into();
                    }
                    let mut all = format!("*{}\r\n", calls.len()).into_bytes();
                    for call in calls {
                        all.extend(self.execute::<true>(&call));
                    }
                    all
                }
            },
            (_, Some((calls, is_over))) => {
                if self.roll(12) == 0 {
                    *is_over = true;
                    return format!("-ERR wrong {}\r\n", id.expect("a number")).into();
                }
                calls.push(words.to_vec());
                b"+QUEUED\r\n".into()
            }
            _ => self.execute::<false>(words),
        }
    }

    /// one turn of one connection, and how many bytes went over it, or that it began
    fn turn(&self, at: play::Slot<'_>, line: &mut Line) -> usize {
        if at.is_flying(play::What::Connect) {
            *line = Line::default();
            if self.roll(10) == 0 {
                // any number of the system does
                at.fail(play::What::Connect, 111);
            } else {
                at.done(play::What::Connect);
            }
            return 1;
        }
        let sent = if at.is_flying(play::What::Send) {
            at.sent([1, 50, 16_000][self.roll(3)])
        } else {
            at.got()
        };
        line.input.extend(&sent);
        while let Some((words, size)) = command(&line.input) {
            line.input.drain(..size);
            let bytes = self.answer(line, &words);
            line.output.extend(bytes);
            if line.left.is_none() && self.roll(40) == 0 {
                let end = [End::Closed, End::Silent, End::Broken][self.roll(3)];
                line.left = Some((self.roll(30), end));
            }
        }
        let room = at.room();
        if room == 0 {
            return sent.len();
        }
        if let Some((0, end)) = line.left {
            match end {
                End::Closed => at.bytes(b""),
                End::Silent => {}
                End::Broken => at.bytes(b"?"),
            }
            line.left = Some((0, End::Silent));
            return sent.len();
        }
        let most = line.left.map_or(usize::MAX, |(left, _)| left);
        let count = [1, 7, usize::MAX][self.roll(3)];
        let count = count.min(room).min(line.output.len()).min(most);
        if count != 0 {
            at.bytes(&line.output.drain(..count).collect::<Vec<_>>());
            if let Some((left, _)) = &mut line.left {
                *left -= count;
            }
        }
        sent.len() + count
    }

    /// what one of them was told is held against what the server has done
    fn judge(&self, what: What, id: u64, end: Result<Option<u64>, redis::Error>) {
        let ran = self.ran.borrow().get(&id).copied().unwrap_or(0);
        let is_write = !what.names().is_empty();
        let said = match end {
            Ok(Some(n)) => {
                assert_eq!((n, ran), (id, usize::from(is_write)), "{what:?}");
                "done"
            }
            Ok(None) => {
                assert_eq!((what, ran), (What::Keep, 0));
                "watched"
            }
            Err(redis::Error::Database(why)) => {
                let is_own = why.message().ends_with(&format!(" {id}"));
                let is_multi = !is_own && why.message() == "NOPERM multi";
                assert!(is_own || is_multi, "{what:?} {id}: {why:?}");
                // the others of a transaction have run
                let is_part = what == What::Both && why.code() == "WRONGTYPE";
                assert!(ran == 0 || is_part, "{what:?} {id}: {why:?}");
                "refused"
            }
            Err(redis::Error::Apart(why)) => {
                assert_eq!(why.message(), "NOPERM multi");
                "apart"
            }
            Err(redis::Error::Unknown { name, .. }) => {
                assert!(what.names().contains(&&*name), "{what:?} {id}: {name:?}");
                "unknown"
            }
            Err(redis::Error::Long) if what == What::Get => "long",
            Err(redis::Error::Form { found: "text", .. }) if !is_write || what == What::Keep => {
                "long"
            }
            Err(error) => {
                use redis::Fault;
                let is_odd = matches!(error, redis::Error::Fault(Fault::Broken(_)));
                assert!(is_odd || error.is_away(), "{what:?} {id}: {error}");
                if is_write {
                    self.never.borrow_mut().push(id);
                }
                "away"
            }
        };
        assert!(ran < 2, "{what:?} {id} ran {ran} times");
        *self.ends.borrow_mut().entry(said).or_default() += 1;
    }

    #[dope_fiber::fiber]
    async fn asker(&self, db: redis::Database) {
        for _ in 0..12 {
            let id = self.count.get();
            self.count.set(id + 1);
            let what = What::ALL[self.roll(What::ALL.len())];
            let limit = timer::Span::ms([1, 40, 60_000][self.roll(3)]);
            let end = what.ask(db, id, limit).await;
            self.judge(what, id, end);
        }
    }
}

/// looks at its connections, less and less often while nothing happens there
struct Server<'a> {
    world: &'a World,
    net: &'a play::Net,
    lines: [Line; 3],
    pause: u64,
}

impl dope_fiber::Op for Server<'_> {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        let this = &mut *self;
        let lines = (1..).zip(&mut this.lines);
        let count = lines.map(|(at, line)| this.world.turn(this.net.at(at), line));
        this.pause = match count.sum::<usize>() {
            0 => (this.pause * 2).clamp(1, 1_000),
            _ => 0,
        };
        turn.by(turn.now().after(timer::Span::ms(this.pause)));
        task::Poll::Pending
    }
}

struct Walk<'a>(&'a World, play::Net);

#[dope_fiber::service]
impl Walk<'_> {
    async fn serve(&mut self, db: redis::Database) {
        use dope_fiber::several::Either;
        let world = self.0;
        let server = Server {
            world,
            net: &self.1,
            lines: Default::default(),
            pause: 0,
        };
        let askers = [(); 5].map(|()| world.asker(db));
        let end = askers.join().select(server).await;
        assert!(matches!(end, Either::Left(_)));
        let ran = world.ran.borrow();
        for id in world.never.borrow().iter() {
            assert_eq!(
                ran.get(id),
                None,
                "{id} ran, and it was said that nothing was done"
            );
        }
    }
}

#[test]
fn walk() {
    let mut all = collections::BTreeMap::<_, usize>::new();
    for seed in 1..=200 {
        let world = World {
            dice: cell::RefCell::new(dope_test::Dice(seed * 0x9e37_79b9)),
            count: cell::Cell::new(1),
            ran: cell::RefCell::default(),
            never: cell::RefCell::default(),
            ends: cell::RefCell::default(),
        };
        common::Play::run(Walk(&world, play::Net::new()));
        for (said, count) in world.ends.take() {
            *all.entry(said).or_default() += count;
        }
    }
    let ends = [
        "apart", "away", "done", "long", "refused", "unknown", "watched",
    ];
    assert!(
        all.keys().eq(&ends) && all.values().all(|count| *count > 20),
        "{all:?}"
    );
}

struct Nothing(common::Peer);

#[dope_fiber::service]
impl Nothing {
    async fn serve(&mut self, db: redis::Database) {
        let none: &[&str] = &[];
        assert_eq!(db.del(none).await, Ok(0));
        assert_eq!(db.mget::<Vec<String>>(none).await, Ok(vec![]));
        let one = db.mget::<[i64; 1]>(none).await;
        assert!(matches!(one, Err(redis::Error::Form { .. })), "{one:?}");
        assert_eq!(db.mset(&[] as &[(&str, &str)]).await, Ok(()));
        assert_eq!(self.0.dials(), 0);
    }
}

/// who asks for nothing has his answer without a server
#[test]
fn nothing() {
    common::Play::run(Nothing(common::Peer::default()));
}
