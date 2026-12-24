pub mod common;

use redis::command;
use std::time;

const SHORT: time::Duration = time::Duration::from_millis(500);

struct Blocks(common::Peer);

#[dope_fiber::service]
impl Blocks {
    async fn serve(&mut self, db: redis::Database) {
        let long = "g".repeat(70_000);
        for (name, args) in [
            ("XREAD", &["BLOCK", "0", "STREAMS", "s", "$"][..]),
            (
                "xread",
                &["count", "BLOCK", "block", "0", "streams", "s", "$"],
            ),
            (
                "XREADGROUP",
                &["GROUP", "STREAMS", "c", "BLOCK", "0", "STREAMS", "s", ">"],
            ),
            (
                "XREADGROUP",
                &["GROUP", "g", "STREAMS", "BLOCK", "0", "STREAMS", "s", ">"],
            ),
            (
                "XREADGROUP",
                &["GROUP", &long, "c", "BLOCK", "0", "STREAMS", "s", ">"],
            ),
            (
                "XREADGROUP",
                &[
                    "NOACK", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", ">",
                ],
            ),
        ] {
            let one = db.raw::<()>(name, args).timeout(SHORT).await;
            assert_eq!(one, Err(redis::Error::Held), "{:?}", args.last());
            let batch = db.multi((command::raw::<()>(name, args),));
            let batch = batch.timeout(SHORT).await;
            assert_eq!(batch, Err(redis::Error::Held), "{:?}", args.last());
        }
        for (name, args) in [
            ("XREAD", &["COUNT", "1", "STREAMS", "BLOCK", "0"][..]),
            ("XREADGROUP", &["GROUP", "g", "BLOCK", "STREAMS", "s", ">"]),
            (
                "XREADGROUP",
                &["GROUP", "BLOCK", "c", "COUNT", "2", "STREAMS", "s", ">"],
            ),
            (
                "XREADGROUP",
                &["GROUP", "a\r\n$5\r\nBLOCK", "c", "STREAMS", "s", ">"],
            ),
        ] {
            let (end, ()) = (
                db.raw::<Option<String>>(name, args),
                self.0.reply(&common::Play::wire(name, args), b"_\r\n", 99),
            )
                .join()
                .await;
            assert_eq!(end, Ok(None), "{args:?}");
        }
    }
}

#[test]
fn blocks() {
    common::Play::run(Blocks(common::Peer::default()));
}

struct Kept(common::Peer);

#[dope_fiber::service]
impl Kept {
    async fn serve(&mut self, db: redis::Database) {
        let peer = &self.0;
        let mut count = 1;
        for (words, is_kept) in [
            (&[&["WATCH", "k"][..], &["UNWATCH"]][..], true),
            (&[&["watch", "k"], &["unwatch"]], true),
            (&[&["WATCH", "k"]], false),
            (&[&["BLPOP", "k", "1"]], true),
            (&[&["WAIT", "1", "10"]], true),
            (&[&["XREAD", "BLOCK", "1", "STREAMS", "s", "$"]], true),
            (&[&["CLIENT", "LIST"], &["client", "id"]], true),
            (&[&["CLIENT", "REPLY", "ON"]], false),
            (&[&["CLIENT"]], false),
            (&[&["SELECT", "2"]], false),
            (&[&["SELECT", "2"], &["UNWATCH"]], false),
            (&[&["RESET"]], false),
        ] {
            let (conn, ()) = (
                db.connection(),
                peer.reply(common::Play::PING, b"+PONG\r\n", 1),
            )
                .join()
                .await;
            let conn = conn.expect("held");
            for words in words {
                let (end, ()) = (
                    conn.raw::<()>(words[0], &words[1..]),
                    peer.reply(&common::Play::wire(words[0], &words[1..]), b"+OK\r\n", 1),
                )
                    .join()
                    .await;
                assert_eq!(end, Ok(()), "{words:?}");
            }
            assert_eq!(peer.dials(), count);
            drop(conn);
            let (pong, ()) = (db.ping(), peer.reply(common::Play::PING, b"+PONG\r\n", 1))
                .join()
                .await;
            assert_eq!(pong, Ok(()));
            count += usize::from(!is_kept);
            assert_eq!(peer.dials(), count, "{words:?}");
        }
        let words = ["CLIENT", "LIST"];
        let (list, ()) = (
            db.raw::<String>(words[0], &words[1..]),
            peer.reply(
                &common::Play::wire(words[0], &words[1..]),
                b"$2\r\nid\r\n",
                1,
            ),
        )
            .join()
            .await;
        assert_eq!(list.as_deref(), Ok("id"), "as `client_list` does");
        let end = db.raw::<()>("CLIENT", ["SETNAME", "x"]).await;
        assert_eq!(end, Err(redis::Error::Held));
    }
}

#[test]
fn kept() {
    common::Play::run(Kept(common::Peer::default()));
}

struct Refused(common::Peer);

#[dope_fiber::service]
impl Refused {
    async fn serve(&mut self, db: redis::Database) {
        let pong = self.0.reply(common::Play::PING, b"+PONG\r\n", 1);
        let (conn, ()) = (db.connection(), pong).join().await;
        let conn = conn.expect("held");
        for (word, error, is_held) in [
            ("select", redis::Error::Held, false),
            ("MULTI", redis::Error::Multi, true),
            ("exec", redis::Error::Multi, true),
            ("DISCARD", redis::Error::Multi, true),
            ("SUBSCRIBE", redis::Error::Stream, true),
            ("UNSUBSCRIBE", redis::Error::Stream, true),
            ("PUNSUBSCRIBE", redis::Error::Stream, true),
            ("SUNSUBSCRIBE", redis::Error::Stream, true),
        ] {
            let error = Err(&error);
            let one = db.raw::<()>(word, ["2"]).timeout(SHORT).await;
            assert_eq!(one.as_ref(), error, "{word}");
            let batch = db.multi((command::raw::<()>(word, ["2"]),));
            let batch = batch.timeout(SHORT).await.map(drop);
            assert_eq!(batch.as_ref(), error, "{word}");
            if is_held {
                let held = conn.raw::<()>(word, ["2"]).timeout(SHORT).await;
                assert_eq!(held.as_ref(), error, "{word}");
            }
        }
    }
}

#[test]
fn refused() {
    common::Play::run(Refused(common::Peer::default()));
}

struct Watch(u16);

#[dope_fiber::service]
impl Watch {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        use redis::command::del;
        use std::io::{Read as _, Write as _};
        db.set("n", 42).await?;
        let id = db.client_id().await?;
        for (key, end) in [("watched", None), ("n", Some((42,)))] {
            use redis::command::get;
            use std::net::TcpStream;
            let conn = db.connection().await?;
            conn.watch(&[key]).await?;
            let mut other = TcpStream::connect(("127.0.0.1", self.0)).expect("other");
            other
                .write_all(b"AUTH a:b\r\nSET watched v\r\n")
                .expect("change");
            let mut bytes = [0; 10];
            other.read_exact(&mut bytes).expect("confirm");
            assert_eq!(&bytes, b"+OK\r\n+OK\r\n");
            assert_eq!(conn.multi((get::<i64>("n"),)).await?, end, "{key}");
            drop(conn);
            assert_eq!(db.client_id().await?, id, "{key}");
        }
        let conn = db.connection().await?;
        conn.watch(&["n"]).await?;
        let none: &[&str] = &[];
        assert!(matches!(conn.multi((del(none),)).await,
            Err(redis::Error::Database(e)) if e.code() == "ERR"));
        drop(conn);
        assert_eq!(db.client_id().await?, id, "EXECABORT forgets the keys");
        let conn = db.connection().await?;
        conn.select(2).await?;
        assert_eq!(conn.get::<Option<i64>>("n").await?, None);
        drop(conn);
        assert_eq!(db.get::<i64>("n").await?, 42);
        assert_ne!(db.client_id().await?, id, "it stands in another database");
        Ok(())
    }
}

#[test]
fn watch() {
    use crate::common::Server;
    let server = Server::start(&[]).expect("Redis");
    let db = Server::config(server.port);
    let end = db.run(Watch(server.port));
    end.expect("worker").expect("commands");
}
