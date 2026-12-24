pub mod common;

use redis::command;

struct Batch(common::Peer);

#[dope_fiber::service]
impl Batch {
    async fn serve(&mut self, db: redis::Database) {
        use dope_fiber::{Op, several::Either};
        use redis::Command;
        let peer = &self.0;
        let get = common::Play::wire("GET", &["n"]);
        let incr = common::Play::wire("INCR", &["n"]);
        let send = common::Play::batch(&[&get, &incr]);
        let reply = b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n$1\r\n4\r\n:5\r\n";
        let (pair, ()) = (
            db.multi((command::get::<i64>("n"), command::incr("n"))),
            peer.reply(&send, reply, 1),
        )
            .join()
            .await;
        assert_eq!(pair, Ok((4, 5)));
        let bad = common::Play::batch(&[&get, &incr, &get]);
        let error = b"+OK\r\n+QUEUED\r\n-NOPERM incr denied\r\n+QUEUED\r\n-EXECABORT cancelled\r\n";
        let (refused, ()) = (
            db.multi((
                command::get::<i64>("n"),
                command::incr("n").checked(),
                command::get::<i64>("n"),
            )),
            peer.reply(&bad, error, 1),
        )
            .join()
            .await;
        assert!(
            matches!(refused, Err(redis::Error::Database(e)) if e.message() == "NOPERM incr denied")
        );
        let calls = [
            Command::raw::<i64>("GET", ["n"]),
            Command::raw::<i64>("INCR", ["n"]),
        ];
        let (refused, ()) = (
            db.multi(&calls[..]),
            peer.reply(
                &send,
                b"+OK\r\n-ERR bad\r\n+QUEUED\r\n-EXECABORT stop\r\n",
                1,
            ),
        )
            .join()
            .await;
        assert!(matches!(refused, Err(redis::Error::Database(e)) if e.message() == "ERR bad"));
        let (short, ()) = (
            db.multi(&calls[..]),
            peer.reply(&send, b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*1\r\n:1\r\n", 99),
        )
            .join()
            .await;
        assert!(matches!(short, Err(redis::Error::Form { .. })));
        for bytes in [
            b"+NO\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n:2\r\n".as_slice(),
            b"+OK\r\n+NO\r\n+QUEUED\r\n*2\r\n:1\r\n:2\r\n",
            b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*1\r\n:1\r\n",
        ] {
            let (out, ()) = (
                db.multi((command::get::<i64>("n"), command::incr("n"))),
                peer.reply(&send, bytes, 99),
            )
                .join()
                .await;
            assert!(matches!(out, Err(redis::Error::Form { .. })));
        }
        for (bytes, is_done) in [
            (
                b"-NOPERM no multi\r\n$1\r\n4\r\n:5\r\n-ERR EXEC without MULTI\r\n".as_slice(),
                true,
            ),
            (
                b"-NOAUTH a\r\n-NOAUTH b\r\n-NOAUTH c\r\n-NOAUTH d\r\n",
                false,
            ),
        ] {
            use std::error::Error as _;
            let (out, ()) = (
                db.multi((command::get::<i64>("n"), command::incr("n"))),
                peer.reply(&send, bytes, 99),
            )
                .join()
                .await;
            let Err(error) = out else {
                panic!("Redis refuses")
            };
            let cause = error.source();
            let is_open = cause.is_some_and(|cause| cause.is::<dope::Unsure>());
            assert_eq!(is_open, is_done, "{error}");
            assert!(!error.is_away());
        }
        let (nil, ()) = (
            db.multi(&calls[..]),
            peer.reply(&send, b"+OK\r\n+QUEUED\r\n+QUEUED\r\n_\r\n", 1),
        )
            .join()
            .await;
        assert_eq!(nil, Err(redis::Error::Watched));
        let (head, tail) = reply.split_at(27);
        let end = peer.reply(&send, head, 1);
        assert!(matches!(
            end.select(db.multi((command::get::<i64>("n"), command::incr("n"))))
                .await,
            Either::Left(())
        ));
        let tail = [tail, b":6\r\n"].concat();
        let (n, ()) = (db.incr("n"), peer.reply(&incr, &tail, 1)).join().await;
        assert_eq!(n, Ok(6));
    }
}

#[test]
fn batch() {
    common::Play::run(Batch(common::Peer::default()));
}

struct Refused(common::Peer);

#[dope_fiber::service]
impl Refused {
    async fn serve(&mut self, db: redis::Database) {
        let peer = &self.0;
        let incr = common::Play::wire("INCR", &["a"]);
        let send = common::Play::batch(&[&incr, &incr]);
        let whole = b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n-WRONGTYPE no\r\n:5\r\n";
        for chunk in [1, 99] {
            let batch = db.multi((command::incr("a").checked(), command::incr("a").checked()));
            let (end, ()) = (batch, peer.reply(&send, whole, chunk)).join().await;
            assert!(matches!(end, Ok((Err(_), Ok(5)))), "{end:?}");
            let reply = b"+OK\r\n-ERR wrong number\r\n+QUEUED\r\n-EXECABORT no\r\n";
            let batch = db.multi((command::incr("a"), command::incr("a")));
            let (end, ()) = (batch, peer.reply(&send, reply, chunk)).join().await;
            assert!(matches!(end, Err(redis::Error::Database(_))), "{end:?}");
            let (next, ()) = (db.incr("a"), peer.reply(&incr, b":6\r\n", chunk))
                .join()
                .await;
            assert_eq!(next, Ok(6), "what was left of the refusal is nobody's");
        }
        let ping = common::Play::PING;
        let watch = common::Play::wire("WATCH", &["a"]);
        let (held, ()) = (db.connection(), peer.reply(ping, b"+PONG\r\n", 1))
            .join()
            .await;
        let Ok(held) = held else {
            panic!("a connection")
        };
        let (seen, ()) = (held.watch(&["a"]), peer.reply(&watch, b"+OK\r\n", 1))
            .join()
            .await;
        assert_eq!(seen, Ok(()));
        let batch = held.multi((command::incr("a"), command::incr("a")));
        let (end, ()) = (batch, peer.reply(&send, b"+OK\r\n-ERR no\r\n", 99))
            .join()
            .await;
        assert!(matches!(end, Err(redis::Error::Database(_))), "{end:?}");
        drop(held);
        peer.reply(b"", b"+QUEUED\r\n-EXECABORT no\r\n", 1).await;
        let (next, ()) = (db.incr("a"), peer.reply(&incr, b":7\r\n", 1)).join().await;
        assert_eq!(next, Ok(7));
        assert_eq!(peer.dials(), 1, "EXECABORT gives the watched lane back");
        for (reply, chunk, is_open) in [
            (b"+OK\r\n-ERR wrong number\r\n".as_slice(), 99, false),
            (b"+OK\r\n+QUEUED\r\n-NOPERM no key\r\n", 1, false),
            (b"-NOPERM no multi\r\n:1\r\n", 99, true),
            (b"+OK\r\n+QUEUED\r\n+QUEUED\r\n", 99, true),
        ] {
            let batch = db.multi((command::incr("a"), command::incr("a")));
            let (end, ()) = (batch, peer.last(&send, reply, chunk)).join().await;
            let is_known = matches!(end, Err(redis::Error::Database(_)));
            assert!(end.is_err() && is_known != is_open, "{end:?}");
        }
    }
}

#[test]
fn refused() {
    common::Play::run(Refused(common::Peer::default()));
}

/// a reply finds no room here: a read may be asked again, of a write nobody knows
#[test]
fn room() {
    use dope::Away;
    use dope_manifold::desk::Miss;
    use redis::Fault;
    use std::error::Error as _;
    let full = Fault::Miss(Miss::Full);
    let read = redis::Error::from(full);
    assert!(read.source().is_some_and(|cause| cause.is::<Away>()));
    let write = redis::Error::Unknown {
        name: "INCR".into(),
        why: Some(full),
    };
    assert!(
        write
            .source()
            .is_some_and(|cause| cause.is::<dope::Unsure>())
    );
}
