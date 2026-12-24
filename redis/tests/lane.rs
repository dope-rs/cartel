pub mod common;

use dope_fiber::several;
use dope_manifold::desk;
use dope_test::play;
use redis::command;

const GET: &[u8] = b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
const INCR: &[u8] = b"*2\r\n$4\r\nINCR\r\n$1\r\nk\r\n";
const PING: &[u8] = common::Play::PING;

struct Lane(common::Peer);

#[dope_fiber::service]
impl Lane {
    async fn serve(&mut self, db: redis::Database) {
        use dope_fiber::Op;
        let peer = &self.0;
        let (number, nil, wrong, error, ()) = (
            db.get::<Option<i64>>("k"),
            db.get::<Option<i64>>("k"),
            db.get::<Vec<i64>>("k"),
            db.get::<Option<i64>>("k"),
            peer.reply(
                &GET.repeat(4),
                b"$4\r\n1234\r\n|1\r\n+k\r\n:0\r\n_\r\n*2\r\n:1\r\n_\r\n!8\r\nERR gone\r\n",
                1,
            ),
        )
            .join()
            .await;
        assert_eq!(number, Ok(Some(1234)));
        assert_eq!(nil, Ok(None));
        assert_eq!(
            wrong,
            Err(redis::Error::Form {
                wanted: "an integer",
                found: "nil",
            })
        );
        assert!(matches!(error, Err(redis::Error::Database(e)) if e.message() == "ERR gone"));
        let none: &[&str] = &[];
        assert_eq!(db.del(none).await, Ok(0));
        assert_eq!(db.mget::<Vec<String>>(none).await, Ok(vec![]));
        assert!(matches!(
            db.mget::<[i64; 1]>(none).await,
            Err(redis::Error::Form { .. })
        ));
        assert_eq!(db.mset(&[] as &[(&str, &str)]).await, Ok(()));
        assert_eq!(db.get::<i64>("k").now_or_never().await, None);
        let send = [
            GET,
            PING,
            INCR,
            b"*2\r\n$4\r\nDECR\r\n$1\r\nk\r\n",
            b"*2\r\n$6\r\nSTRLEN\r\n$1\r\nk\r\n",
            b"*2\r\n$3\r\nTTL\r\n$1\r\nk\r\n",
            b"*2\r\n$4\r\nTYPE\r\n$1\r\nk\r\n",
            b"*1\r\n$6\r\nDBSIZE\r\n",
            b"*2\r\n$7\r\nPERSIST\r\n$1\r\nk\r\n",
            b"*2\r\n$8\r\nBITCOUNT\r\n$1\r\nk\r\n",
            b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nx\r\n",
            b"*3\r\n$6\r\nAPPEND\r\n$1\r\nk\r\n$1\r\ny\r\n",
            b"*2\r\n$6\r\nEXISTS\r\n$1\r\nk\r\n",
            b"*2\r\n$3\r\nDEL\r\n$1\r\nk\r\n",
            b"*2\r\n$6\r\nUNLINK\r\n$1\r\nk\r\n",
            b"*4\r\n$4\r\nHSET\r\n$1\r\nh\r\n$1\r\nf\r\n$1\r\nv\r\n",
            b"*2\r\n$4\r\nHLEN\r\n$1\r\nh\r\n",
            b"*3\r\n$7\r\nHEXISTS\r\n$1\r\nh\r\n$1\r\nf\r\n",
            b"*3\r\n$4\r\nHGET\r\n$1\r\nh\r\n$1\r\nf\r\n",
            b"*2\r\n$5\r\nHVALS\r\n$1\r\nh\r\n",
            b"*3\r\n$5\r\nLPUSH\r\n$1\r\nl\r\n$1\r\na\r\n",
            b"*3\r\n$5\r\nRPUSH\r\n$1\r\nl\r\n$1\r\nb\r\n",
            b"*2\r\n$4\r\nLLEN\r\n$1\r\nl\r\n",
            b"*2\r\n$4\r\nLPOP\r\n$1\r\nl\r\n",
            b"*2\r\n$4\r\nRPOP\r\n$1\r\nl\r\n",
            b"*4\r\n$4\r\nZADD\r\n$1\r\nz\r\n$1\r\n3\r\n$1\r\nm\r\n",
            b"*2\r\n$5\r\nZCARD\r\n$1\r\nz\r\n",
            b"*3\r\n$5\r\nZRANK\r\n$1\r\nz\r\n$1\r\nm\r\n",
            b"*3\r\n$6\r\nZSCORE\r\n$1\r\nz\r\n$1\r\nm\r\n",
            b"*4\r\n$6\r\nZRANGE\r\n$1\r\nz\r\n$1\r\n0\r\n$2\r\n-1\r\n",
        ]
        .concat();
        let replies = b"$1\r\n4\r\n+PONG\r\n:5\r\n:4\r\n:1\r\n\
            :-1\r\n+string\r\n:1\r\n:0\r\n:3\r\n\
            +OK\r\n:2\r\n:1\r\n:1\r\n:0\r\n\
            :1\r\n:1\r\n:1\r\n$1\r\nv\r\n*1\r\n$1\r\nv\r\n\
            :1\r\n:2\r\n:2\r\n$1\r\na\r\n$1\r\nb\r\n\
            :1\r\n:1\r\n:0\r\n,3\r\n*1\r\n$1\r\nm\r\n";
        let a = (
            db.get::<i64>("k"),
            db.ping(),
            db.incr("k"),
            db.decr("k"),
            db.strlen("k"),
        )
            .try_join();
        let b = (
            db.ttl("k"),
            db.type_("k"),
            db.dbsize(),
            db.persist("k"),
            db.bitcount("k", None),
        )
            .try_join();
        let c = (
            db.set("k", "x"),
            db.append("k", "y"),
            db.exists(&["k"]),
            db.del(&["k"]),
            db.unlink(&["k"]),
        )
            .try_join();
        let d = (
            db.hset("h", &[("f", "v")]),
            db.hlen("h"),
            db.hexists("h", "f"),
            db.hget::<Option<Vec<u8>>>("h", "f"),
            db.hvals::<Vec<Vec<u8>>>("h"),
        )
            .try_join();
        let e = (
            db.lpush("l", &["a"]),
            db.rpush("l", &["b"]),
            db.llen("l"),
            db.lpop::<Option<Vec<u8>>>("l", None),
            db.rpop::<Option<Vec<u8>>>("l", None),
        )
            .try_join();
        let f = (
            db.zadd("z", &[(3.0, "m")]),
            db.zcard("z"),
            db.zrank("z", "m"),
            db.zscore("z", "m"),
            db.zrange::<Vec<Vec<u8>>>("z", 0, -1),
        )
            .try_join();
        let ((a, b, c), (d, e, f), ()) = (
            (a, b, c).join(),
            (d, e, f).join(),
            peer.reply(&send, replies, 1),
        )
            .join()
            .await;
        assert_eq!(a, Ok((4, (), 5, 4, 1)));
        assert_eq!(b, Ok((-1, "string".into(), 1, false, 3)));
        assert_eq!(c, Ok(((), 2, 1, 1, 0)));
        assert_eq!(
            d,
            Ok((1, 1, true, Some(b"v".to_vec()), vec![b"v".to_vec()]))
        );
        assert_eq!(e, Ok((1, 2, 2, Some(b"a".to_vec()), Some(b"b".to_vec()))));
        assert_eq!(f, Ok((1, 1, Some(0), Some(3.0), vec![b"m".to_vec()])));
        let send = [GET, GET, PING].concat();
        let mut replies = b"$196608\r\n".to_vec();
        replies.extend(vec![1; 196608]);
        replies.extend(b"\r\n$262144\r\n");
        replies.extend(vec![2; 262144]);
        replies.extend(b"\r\n+PONG\r\n");
        let (big, long, next, ()) = (
            db.get::<Vec<u8>>("k"),
            db.get::<Vec<u8>>("k"),
            db.ping(),
            peer.reply(&send, &replies, usize::MAX),
        )
            .join()
            .await;
        assert_eq!(big, Ok(vec![1; 196608]));
        assert_eq!(long, Err(redis::Error::Long));
        assert_eq!(next, Ok(()));
        for part in [b"".as_slice(), b"$4\r\nab"] {
            let end = peer.reply(GET, part, 99);
            assert!(matches!(
                end.select(db.get::<String>("k")).await,
                several::Either::Left(())
            ));
            let tail = if part.is_empty() {
                b"$4\r\nabcd\r\n+PONG\r\n".as_slice()
            } else {
                b"cd\r\n+PONG\r\n"
            };
            let (pong, ()) = (db.ping(), peer.reply(PING, tail, 1)).join().await;
            assert_eq!(pong, Ok(()));
        }
        let end = peer.last(GET, b"$5\r\na", 1);
        let (lost, ()) = (db.get::<String>("k"), end).join().await;
        assert_eq!(
            lost,
            Err(redis::Error::Fault(redis::Fault::Miss(desk::Miss::Lost)))
        );
        let (pong, ()) = (db.ping(), peer.reply(PING, b"+PONG\r\n", 1)).join().await;
        assert_eq!(pong, Ok(()));
    }
}

#[test]
fn lane() {
    common::Play::run(Lane(common::Peer::default()));
}

struct Replica(common::Peer);

#[dope_fiber::service]
impl Replica {
    async fn serve(&mut self, db: redis::Database) {
        use dope_fiber::Op;
        use redis::command::incr;
        let peer = &self.0;
        let (error, ()) = (db.incr("k"), peer.reply(INCR, b"-MASTERDOWN wait\r\n", 1))
            .join()
            .await;
        assert!(matches!(error, Err(redis::Error::Database(e)) if e.code() == "MASTERDOWN"));
        let send = [INCR, GET, PING].concat();
        let write = async move {
            let error = db.incr("k").await;
            assert!(
                matches!(error, Err(redis::Error::Database(e)) if e.message() == "READONLY replica")
            );
            db.incr("k").await
        };
        let serve = async move {
            peer.reply(&send, b"-READONLY replica\r\n:8\r\n+PONG\r\n", 1)
                .await;
            assert_eq!(peer.dials(), 1);
            peer.reply(INCR, b":9\r\n", 1).await;
        };
        let (next, value, pong, ()) = (write, db.get::<i64>("k"), db.ping(), serve).join().await;
        assert_eq!((next, value, pong), (Ok(9), Ok(8), Ok(())));
        assert_eq!(peer.dials(), 2);
        let (conn, ()) = (db.connection(), peer.reply(PING, b"+PONG\r\n", 1))
            .join()
            .await;
        let conn = conn.expect("held");
        let batch = common::Play::batch(&[INCR]);
        let (error, ()) = (
            conn.multi((incr("k"),)),
            peer.reply(&batch, b"+OK\r\n+QUEUED\r\n*1\r\n-READONLY moved\r\n", 1),
        )
            .join()
            .await;
        assert!(matches!(error, Err(redis::Error::Database(e)) if e.code() == "READONLY"));
        assert!(matches!(
            conn.ping().select(peer.reply(PING, b"", 1)).await,
            several::Either::Left(Err(redis::Error::Fault(redis::Fault::Miss(
                desk::Miss::Lost
            ))))
        ));
        drop(conn);
        let (pong, ()) = (db.ping(), peer.reply(PING, b"+PONG\r\n", 1)).join().await;
        assert_eq!(pong, Ok(()));
        assert_eq!(peer.dials(), 3);
    }
}

#[test]
fn replica() {
    common::Play::run(Replica(common::Peer::default()));
}

struct Every(common::Peer, usize);

#[dope_fiber::service]
impl Every {
    async fn serve(&mut self, db: redis::Database) {
        const ALL: &[u8] = b"$2\r\nab\r\n*1\r\n$1\r\nc\r\n+PONG\r\n";
        let cut = self.1;
        let send = [GET, GET, PING].concat();
        let serve = self.0.last(&send, &ALL[..cut], 1 + cut % 5);
        let (one, two, three, ()) = (
            db.get::<String>("k"),
            db.get::<Vec<String>>("k"),
            db.ping(),
            serve,
        )
            .join()
            .await;
        let lost = redis::Error::Fault(redis::Fault::Miss(desk::Miss::Lost));
        let is_there = [8, 19, 26].map(|end| cut >= end);
        assert_eq!(one.is_ok(), is_there[0], "{cut}");
        assert_eq!(two.is_ok(), is_there[1], "{cut}");
        assert_eq!(three.is_ok(), is_there[2], "{cut}");
        assert_eq!(
            one.unwrap_or_else(|error| error.to_string()),
            if is_there[0] {
                "ab".into()
            } else {
                lost.to_string()
            }
        );
        assert_eq!(
            two.unwrap_or_else(|error| vec![error.to_string()]),
            if is_there[1] {
                vec!["c".to_owned()]
            } else {
                vec![lost.to_string()]
            }
        );
    }
}

#[test]
fn every() {
    for cut in 0..=26 {
        common::Play::run(Every(common::Peer::default(), cut));
    }
}

struct Leave(common::Peer);

#[dope_fiber::service]
impl Leave {
    async fn serve(&mut self, db: redis::Database) {
        let peer = &self.0;
        let big = vec![b'x'; 300_000];
        let leaves = block! {
            let end = db.set("k", &big).timeout(std::time::Duration::from_millis(30)).await;
            assert_eq!(end, Err(redis::Error::Late));
        };
        let serve = block! {
            peer.reply(INCR, b"", 1).await;
            dope_fiber::time::sleep(std::time::Duration::from_millis(60)).await;
            peer.reply(b"", b":7\r\n", 1).await;
        };
        let (count, (), ()) = (db.incr("k"), leaves, serve).join().await;
        assert_eq!(count, Ok(7));
        for push in [
            b">2\r\n+invalidate\r\n*1\r\n+k\r\n:8\r\n".as_slice(),
            b"|0\r\n>2\r\n+invalidate\r\n*1\r\n+k\r\n:1\r\n:2\r\n",
        ] {
            let (one, two, ()) = (
                db.incr("k"),
                db.incr("k"),
                peer.reply(&INCR.repeat(2), push, 99),
            )
                .join()
                .await;
            for end in [one, two] {
                let name = String::from("INCR");
                let why = Some(redis::Fault::Broken(0));
                assert_eq!(end, Err(redis::Error::Unknown { name, why }));
            }
        }
    }
}

#[test]
fn leave() {
    common::Play::run(Leave(common::Peer::default()));
}

struct Midway(common::Peer);

#[dope_fiber::service]
impl Midway {
    async fn serve(&mut self, db: redis::Database) {
        const TURN: std::time::Duration = common::Peer::TURN;
        let peer = &self.0;
        let net = &peer.0;
        let big = vec![b'x'; 300_000];
        let gives = block! {
            let end = db.set("k", &big).timeout(TURN * 60).await;
            assert_eq!(end, Err(redis::Error::Late), "the command is not whole");
        };
        let asks = block! {
            dope_fiber::time::sleep(TURN * 20).await;
            assert_eq!(db.incr("k").await, Ok(7), "nobody but him who gave up");
        };
        let serve = block! {
            peer.open().await;
            while !net.at(1).is_flying(play::What::Connect) && !net.at(2).is_flying(play::What::Connect) {
                if net.at(1).is_flying(play::What::Send) {
                    let part = net.at(1).sent(1_000);
                    assert!(!part.starts_with(b"*2"), "a stranger inside of a command");
                }
                dope_fiber::time::sleep(TURN).await;
            }
            peer.reply(INCR, b":7\r\n", 1).await;
        };
        let ((), (), ()) = (gives, asks, serve).join().await;
    }
}

#[test]
fn midway() {
    common::Play::run(Midway(common::Peer::default()));
}

/// a batch whose asker is told before all of it has gone out, and whether he keeps the lane
struct Half(common::Peer, &'static str, bool);

#[dope_fiber::service]
impl Half {
    async fn serve(&mut self, db: redis::Database) {
        const TURN: std::time::Duration = common::Peer::TURN;
        let (peer, word, is_held) = (&self.0, self.1, self.2);
        let net = &peer.0;
        let big = vec![b'x'; 300_000];
        let asks = block! {
            let batch = (command::set("a", &big), command::set("b", &big));
            let end = if is_held {
                let conn = db.connection().await.expect("held");
                let end = conn.multi(batch).await.map(drop);
                let lost = redis::Fault::Miss(desk::Miss::Lost);
                assert_eq!(conn.ping().await, Err(redis::Error::Fault(lost)), "{word}");
                end
            } else {
                db.multi(batch).await.map(drop)
            };
            assert!(matches!(&end, Err(redis::Error::Database(e)) if e.message() == word), "{end:?}");
            let next = db.ping().timeout(TURN * 100).await;
            assert_eq!(next, Ok(()), "{word}: who asks next waits");
        };
        let serve = block! {
            peer.open().await;
            if is_held {
                assert_eq!(peer.sent().await, PING);
                peer.say(b"+PONG\r\n", 99).await;
            }
            peer.take(310_000).await;
            peer.say(format!("+OK\r\n-{word}\r\n").as_bytes(), 99).await;
            peer.again().await;
            assert!(!net.log().contains(&play::What::Reset), "{word}: cut and not closed");
            peer.reply(PING, b"+PONG\r\n", 1).await;
        };
        let ((), ()) = (asks, serve).join().await;
    }
}

#[test]
fn half() {
    use dope_fiber::Service as _;
    use redis::Config;
    use std::{num::NonZeroU32, str::FromStr as _};
    let Ok(mut config) = Config::from_str("redis://127.0.0.1");
    config.max_connections = Some(NonZeroU32::MIN);
    for word in ["ERR other", "OOM no memory", "READONLY replica"] {
        for is_held in [false, true] {
            use crate::common::Told;
            use dope_test::play::Engine;
            let half = Half(common::Peer::default(), word, is_held);
            let end = half.run::<Engine, Told, 8>(&config);
            end.expect("worker");
            assert_eq!(Told::take(), Vec::<String>::new(), "{word}");
        }
    }
}

/// a server that says OK before it has heard all of it
struct Early(common::Peer);

#[dope_fiber::service]
impl Early {
    async fn serve(&mut self, db: redis::Database) {
        let peer = &self.0;
        let big = vec![b'x'; 300_000];
        let asks = block! {
            assert_eq!(db.set("k", &big).await, Ok(()));
            let next = db.ping().timeout(common::Peer::TURN * 100).await;
            assert_eq!(next, Ok(()), "nobody says the rest");
        };
        let serve = block! {
            peer.open().await;
            peer.take(160_000).await;
            peer.say(b"+OK\r\n", 99).await;
            peer.again().await;
            peer.reply(PING, b"+PONG\r\n", 1).await;
        };
        let ((), ()) = (asks, serve).join().await;
    }
}

#[test]
fn early() {
    common::Play::run(Early(common::Peer::default()));
}

/// MULTI alone is refused, so its commands go on without it
struct Apart(common::Peer);

#[dope_fiber::service]
impl Apart {
    async fn serve(&mut self, db: redis::Database) {
        let peer = &self.0;
        let big = "x".repeat(300_000);
        let calls = ["a", "b"].map(|key| common::Play::wire("SET", &[key, &big]));
        let whole = common::Play::batch(&[&calls[0], &calls[1]]).len();
        let asks = block! {
            let batch = db.multi((command::set("a", &big), command::set("b", &big)));
            let end = batch.timeout(common::Peer::TURN * 500).await;
            assert!(matches!(&end, Err(redis::Error::Database(e)) if e.code() == "NOPERM"), "{end:?}");
        };
        let serve = block! {
            peer.open().await;
            let sent = peer.take(310_000).await;
            peer.say(b"-NOPERM multi\r\n-READONLY replica\r\n", 99).await;
            assert_eq!(sent + peer.take(whole - sent).await, whole);
            peer.say(b"-READONLY replica\r\n-ERR EXEC without MULTI\r\n", 99).await;
        };
        let ((), ()) = (asks, serve).join().await;
    }
}

#[test]
fn apart() {
    common::Play::run(Apart(common::Peer::default()));
}
