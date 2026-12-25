pub mod common;

use dope::timer;
use dope_fiber::resource::store;

type Keys = <redis::Database as store::Behind<i32>>::Keys;
type Mark = <redis::Database as store::Behind<i32>>::Mark;

const FOUND: [&[u8]; 3] = [b"_\r\n", b":900\r\n", b"$3\r\none\r\n"];
const ALL: &[u8] = b">2\r\n$10\r\ninvalidate\r\n_\r\n";

fn word(key: &str) -> Vec<u8> {
    let size = key.len();
    format!(">2\r\n$10\r\ninvalidate\r\n*1\r\n${size}\r\n{key}\r\n").into()
}

fn keys(db: redis::Database) -> Keys {
    <redis::Database as store::Store<i32>>::keys(db, "k")
}

#[dope_fiber::fiber]
async fn read(keys: &Keys) -> store::Read<Mark> {
    <redis::Database as store::Behind<i32>>::read(keys, &1).await
}

fn news(keys: &Keys) -> Vec<Option<i32>> {
    let mut all = Vec::new();
    while let Some(news) = <redis::Database as store::Behind<i32>>::news(keys) {
        use dope_fiber::resource::store::News;
        all.push(match news {
            News::Gone(key) => Some(key),
            News::Lost => None,
        });
    }
    all
}

/// `told` stands before the answer `at`, or behind the last
struct Look {
    peer: common::Peer,
    told: Vec<u8>,
    at: usize,
    chunk: usize,
    news: Vec<Option<i32>>,
}

#[dope_fiber::service]
impl Look {
    async fn serve(&mut self, db: redis::Database) {
        let keys = &keys(db);
        let peer = &self.peer;
        let (told, at, chunk) = (&self.told, self.at, self.chunk);
        let redis = dope_fiber::block! {
            peer.open().await;
            let asked = peer.sent().await;
            let set = b"*6\r\n$3\r\nSET\r\n$3\r\nk:1\r\n$17\r\n\xff";
            let rest = b"\r\n$2\r\nNX\r\n$2\r\nPX\r\n$4\r\n5000\r\n\
                *2\r\n$4\r\nPTTL\r\n$3\r\nk:1\r\n*2\r\n$3\r\nGET\r\n$3\r\nk:1\r\n";
            assert!(asked.starts_with(set) && asked.ends_with(rest));
            let mut bytes = FOUND[..at].concat();
            bytes.extend(told);
            bytes.extend(FOUND[at..].concat());
            peer.say(&bytes, chunk).await;
        };
        let (found, ()) = (read(keys), redis).join().await;
        let store::Read::Found(text, left) = found else {
            panic!("a text was there")
        };
        assert_eq!((&*text, left), (&b"one"[..], timer::Span::ms(900)));
        assert_eq!(news(keys), self.news, "before {at}, {chunk} at a time");
    }
}

/// what Redis says before its answer is past, what it says behind it is news
#[test]
fn look() {
    let cases = [
        (word("k:1"), vec![], vec![Some(1)]),
        (word("k:2"), vec![Some(2)], vec![Some(2)]),
        (word("j:1"), vec![], vec![]),
        (word("k"), vec![], vec![]),
        (
            [word("k:1"), word("k:2")].concat(),
            vec![Some(2)],
            vec![Some(1), Some(2)],
        ),
        (ALL.into(), vec![None], vec![None]),
        (b">1\r\n+later\r\n".into(), vec![], vec![]),
    ];
    for (told, before, behind) in cases {
        for (at, chunk) in (0..4).flat_map(|at| [1, 7, 99].map(|chunk| (at, chunk))) {
            let news = if at == 3 { &behind } else { &before };
            common::Play::run(Look {
                peer: common::Peer::default(),
                told: told.clone(),
                at,
                chunk,
                news: news.clone(),
            });
        }
    }
}

struct Fill {
    peer: common::Peer,
    says: Vec<u8>,
    chunk: usize,
    news: Vec<Option<i32>>,
}

#[dope_fiber::service]
impl Fill {
    async fn serve(&mut self, db: redis::Database) {
        let keys = &keys(db);
        let peer = &self.peer;
        let (says, chunk) = (&self.says, self.chunk);
        let redis = dope_fiber::block! {
            peer.open().await;
            let asked = peer.sent().await;
            let own = &asked[27..44];
            let mark = [b"+OK\r\n:5000\r\n$17\r\n", own, b"\r\n"].concat();
            peer.say(&mark, 99).await;
            let asked = peer.sent().await;
            assert!(asked.starts_with(b"*7\r\n$7\r\nEVALSHA\r\n"));
            peer.say(b"-NOSCRIPT No matching script\r\n", chunk).await;
            let asked = peer.sent().await;
            assert!(asked.starts_with(b"*7\r\n$4\r\nEVAL\r\n"));
            peer.say(says, chunk).await;
        };
        let fills = dope_fiber::block! {
            let store::Read::Vacant(mark) = read(keys).await else {
                panic!("nothing was there")
            };
            let life = timer::Span::ms(900);
            <redis::Database as store::Behind<i32>>::fill(keys, mark, b"one", life).await;
        };
        ((), ()) = (fills, redis).join().await;
        assert_eq!(news(keys), self.news, "{:?}", self.says.escape_ascii());
        assert!(<redis::Database as store::Behind<i32>>::is_heard(keys));
    }
}

/// one's own write comes back behind the answer, and what follows it is news
#[test]
fn fill() {
    let own = word("k:1");
    for (says, news) in [
        ([b":1\r\n", &*own].concat(), vec![]),
        ([b":1\r\n", &*own, &*own].concat(), vec![Some(1)]),
        ([b":0\r\n", &*own].concat(), vec![Some(1)]),
        (b":0\r\n".into(), vec![]),
        ([b":1\r\n", &*word("k:2")].concat(), vec![None]),
        ([b":1\r\n", &*own, &*word("k:2")].concat(), vec![Some(2)]),
    ] {
        for chunk in [1, 7, 99] {
            common::Play::run(Fill {
                peer: common::Peer::default(),
                says: says.clone(),
                chunk,
                news: news.clone(),
            });
        }
    }
}

struct Odd(common::Peer, &'static [u8]);

#[dope_fiber::service]
impl Odd {
    async fn serve(&mut self, db: redis::Database) {
        let keys = &keys(db);
        let (peer, says) = (&self.0, self.1);
        let redis = dope_fiber::block! {
            peer.open().await;
            peer.sent().await;
            peer.say(says, 99).await;
        };
        let (end, ()) = (read(keys), redis).join().await;
        assert!(matches!(end, store::Read::Away));
        assert!(!<redis::Database as store::Behind<i32>>::is_heard(keys));
        assert_eq!(news(keys), [None], "{:?}", says.escape_ascii());
    }
}

/// a reply that cannot be one ends the connection, and with it all that was read there
#[test]
fn odd() {
    for says in [
        b">2\r\n$10\r\ninvalidate\r\n:1\r\n".as_slice(),
        b">2\r\n$10\r\ninvalidate\r\n*1\r\n:1\r\n",
        b">x\r\n",
        b"_\r\n:1\r\n?\r\n",
    ] {
        common::Play::run(Odd(common::Peer::default(), says));
    }
}

struct Quiet(common::Peer);

#[dope_fiber::service]
impl Quiet {
    async fn serve(&mut self, db: redis::Database) {
        use dope_fiber::time::sleep;
        use redis::defaults::SILENCE;
        let (keys, peer) = (&keys(db), &self.0);
        let is_heard = || <redis::Database as store::Behind<i32>>::is_heard(keys);
        let redis = dope_fiber::block! {
            peer.open().await;
            peer.sent().await;
            peer.say(&FOUND.concat(), 99).await;
            for _ in 0..20 {
                assert_eq!(peer.sent().await, common::Play::PING);
                assert!(is_heard(), "it has said that it lives");
                peer.say(b"+PONG\r\n", 99).await;
            }
            assert_eq!(peer.sent().await, common::Play::PING);
            sleep(SILENCE).await;
        };
        let (found, ()) = (read(keys), redis).join().await;
        assert!(matches!(found, store::Read::Found(..)));
        assert!(!is_heard() && news(keys) == [None]);
    }
}

/// a Redis that is silent is asked whether it lives, and one that does not say so does not tell
#[test]
fn quiet() {
    common::Play::run(Quiet(common::Peer::default()));
}
