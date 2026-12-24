pub mod common;

use std::str::FromStr as _;

const HELLO: &[u8] = b"*5\r\n$5\r\nHELLO\r\n$1\r\n3\r\n$4\r\nAUTH\r\n$7\r\ndefault\r\n$2\r\npw\r\n";

struct Start {
    peer: common::Peer,
    send: Vec<u8>,
    reply: Vec<u8>,
}

#[dope_fiber::service]
impl Start {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        let (first, ()) = (db.ping(), self.peer.reply(&self.send, &self.reply, 1))
            .join()
            .await;
        first
    }
}

#[test]
fn refused() {
    let met = str::from_utf8(common::Peer::MET).expect("letters");
    let rest =
        b"*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n*3\r\n$6\r\nCLIENT\r\n$7\r\nSETNAME\r\n$1\r\nx\r\n";
    for (prior, words) in [
        (String::new(), "NOAUTH required"),
        (String::new(), "WRONGPASS wrong"),
        (met.into(), "ERR DB index is out of range"),
        (format!("{met}+OK\r\n"), "NOPERM denied"),
        (String::new(), "LOADING data"),
        (String::new(), "BUSY wait"),
        (String::new(), "MASTERDOWN wait"),
        (String::new(), "ERR max number of clients reached"),
    ] {
        let mut db = redis::Config::from_str("redis://:pw@127.0.0.1/1").expect("taken");
        db.name = Some("x".into());
        let service = Start {
            peer: common::Peer::default(),
            send: [HELLO, rest].concat(),
            reply: format!("{prior}-{words}\r\n").into_bytes(),
        };
        assert!(matches!(common::Play::with(db, service),
            Err(redis::Error::Fault(redis::Fault::Denied(redis::Error::Database(report)))) if report.message() == words));
    }
}

struct Old(common::Peer, String, bool);

#[dope_fiber::service]
impl Old {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        let (peer, hello, is_taken) = (&self.0, self.1.as_bytes(), self.2);
        let says = async move {
            peer.reply(HELLO, hello, 7).await;
            if is_taken {
                peer.reply(common::Play::PING, b"+PONG\r\n", 1).await;
            }
        };
        let (end, ()) = (db.ping(), says).join().await;
        end
    }
}

/// Redis 7 is the ground, and an older one is told so
#[test]
fn old() {
    let says = |version: &str| {
        let size = version.len();
        format!(
            "%7\r\n$6\r\nserver\r\n$5\r\nredis\r\n$7\r\nversion\r\n${size}\r\n{version}\r\n\
             $5\r\nproto\r\n:3\r\n$2\r\nid\r\n:9\r\n$4\r\nmode\r\n$10\r\nstandalone\r\n\
             $4\r\nrole\r\n$6\r\nmaster\r\n$7\r\nmodules\r\n*0\r\n"
        )
    };
    let ask = |hello: String, is_taken: bool| {
        let Ok(db) = redis::Config::from_str("redis://:pw@127.0.0.1");
        common::Play::with(db, Old(common::Peer::default(), hello, is_taken))
    };
    for (hello, found) in [
        (says("6.2.14"), "6.2.14"),
        (says("7a"), "7a"),
        (
            "-ERR unknown command `HELLO`, with args\r\n".into(),
            "ERR unknown command `HELLO`, with args",
        ),
        (
            "-NOPROTO unsupported protocol version\r\n".into(),
            "NOPROTO unsupported protocol version",
        ),
    ] {
        let Err(redis::Error::Fault(redis::Fault::Denied(cause))) = ask(hello, false) else {
            panic!("{found} is taken")
        };
        let text = cause.to_string();
        assert!(
            text.contains("Redis 7 or later") && text.contains(found),
            "{text}"
        );
    }
    for version in ["7.0.0", "7.4.10", "8.2.1", "10.0.0"] {
        assert_eq!(ask(says(version), true), Ok(()), "{version}");
    }
}

struct Retry(common::Peer);

#[dope_fiber::service]
impl Retry {
    async fn serve(&mut self, db: redis::Database) {
        let mut last = None;
        for _ in 0..2 {
            use std::ptr::eq;
            let (result, ()) = (db.ping(), self.0.reply(HELLO, b"-WRONGPASS wrong\r\n", 64))
                .join()
                .await;
            let Err(redis::Error::Fault(redis::Fault::Denied(cause))) = result else {
                panic!("{result:?}")
            };
            assert!(
                matches!(cause, redis::Error::Database(report) if report.code() == "WRONGPASS")
            );
            assert!(eq(*last.get_or_insert(cause), cause));
        }
        let (result, ()) = (db.ping(), self.0.reply(HELLO, b"+NO\r\n", 64))
            .join()
            .await;
        assert!(matches!(
            result,
            Err(redis::Error::Fault(redis::Fault::Denied(
                redis::Error::Broken { at: 0 }
            )))
        ));
        let peer = &self.0;
        let accept = async move {
            peer.reply(HELLO, common::Peer::MET, 1).await;
            peer.reply(common::Play::PING, b"+PONG\r\n", 1).await;
        };
        let (result, ()) = (db.ping(), accept).join().await;
        assert_eq!(result, Ok(()));
    }
}

#[test]
fn retry() {
    let Ok(db) = redis::Config::from_str("redis://:pw@127.0.0.1");
    common::Play::with(db, Retry(common::Peer::default()));
}

struct Connect(common::Peer);

#[dope_fiber::service]
impl Connect {
    async fn serve(&mut self, db: redis::Database) {
        use dope_manifold::desk::Miss;
        const SIZE: &[u8] = b"*1\r\n$6\r\nDBSIZE\r\n";
        const NAME: &[u8] = b"*3\r\n$6\r\nCLIENT\r\n$7\r\nSETNAME\r\n$1\r\nx\r\n";
        let peer = &self.0;
        let accept = async move {
            peer.reply(HELLO, common::Peer::MET, 1).await;
            peer.reply(SIZE, b":0\r\n", 1).await;
            peer.reply(NAME, b"+OK\r\n", 1).await;
            peer.last(common::Play::PING, b"", 1).await;
        };
        let (lost, ()) = (db.ping(), accept).join().await;
        assert_eq!(
            lost,
            Err(redis::Error::Fault(redis::Fault::Miss(Miss::Lost)))
        );
        for (reply, found) in [
            (b":1\r\n".as_slice(), "1"),
            (b"-ERR busy\r\n", "ERR busy"),
            (b"-0\r\n", "0"),
        ] {
            let refuse = async move {
                use dope_test::play::What;
                peer.reply(HELLO, common::Peer::MET, 1).await;
                peer.reply(SIZE, reply, 1).await;
                assert!(peer.0.at(1).got().is_empty());
                assert!(!peer.0.at(1).is_flying(What::Send));
            };
            let (one, two, ()) = (db.ping(), db.ping(), refuse).join().await;
            assert_eq!(one, two);
            let Err(redis::Error::Fault(redis::Fault::Denied(cause))) = one else {
                panic!("{one:?}")
            };
            let text = cause.to_string();
            assert!(matches!(cause, redis::Error::Connect { wanted, found: got }
                if wanted.as_ref() == "0" && got.as_ref() == found));
            assert!(text.contains('0') && text.contains(found), "{text}");
            assert!(peer.0.at(1).got().is_empty());
        }
        let again = async move {
            peer.reply(HELLO, common::Peer::MET, 1).await;
            peer.reply(SIZE, b":0\r\n", 1).await;
            peer.reply(NAME, b"$2\r\nOK\r\n", 1).await;
            peer.reply(common::Play::PING, b"+PONG\r\n", 1).await;
        };
        let (pong, ()) = (db.ping(), again).join().await;
        assert_eq!(pong, Ok(()));
    }
}

#[test]
fn connect() {
    use redis::command::{client_setname, dbsize};
    let Ok(mut db) = redis::Config::from_str("redis://:pw@127.0.0.1");
    assert!(matches!(
        db.after_connect(client_setname(&vec![0; 65536]), "OK"),
        Err(redis::Error::Room { .. })
    ));
    for (name, error) in [
        ("MULTI", redis::Error::Multi),
        ("SUBSCRIBE", redis::Error::Stream),
    ] {
        use redis::Command;
        let own = Command::raw::<()>(name, ());
        assert_eq!(db.after_connect(own, "OK"), Err(error));
    }
    db.after_connect(dbsize(), "0").expect("size");
    db.after_connect(client_setname("x"), "OK").expect("name");
    common::Play::with(db, Connect(common::Peer::default()));
}

#[test]
fn urls() {
    for (url, peer, database) in [
        ("redis://me:p%40ss@[::1]:6380/%32", "[::1]:6380", Some(2)),
        ("redis://127.0.0.1", "127.0.0.1:6379", None),
    ] {
        let Ok(config) = redis::Config::from_str(url);
        let address = config.address.expect("an address");
        assert_eq!(address.peer.to_string(), peer);
        assert_eq!(address.database, database);
        let password = address.login.map(|login| login.password.to_vec());
        assert_eq!(password, database.map(|_| b"p@ss".to_vec()));
    }
}

struct Never;

#[dope_fiber::service]
impl Never {
    async fn serve(&mut self, _db: redis::Database) {}
}

#[test]
fn secret() {
    for (url, part) in [
        ("redis://bob:secret@host:63x9/1", "a port is a number"),
        ("redis://bob:secret%xy@host/1", "password"),
        ("http://bob:secret@host/1", "scheme"),
        ("bob:secret@host/1", "address"),
        ("redis://bob:secret@host/one", "database"),
        ("redis://secret@host", "without a password"),
    ] {
        use dope_fiber::resource::Error;
        let Ok(config) = redis::Config::from_str(url);
        let Err(Error::Open(cause)) = config.run(Never) else {
            panic!("{url} is no address")
        };
        let text = format!("{cause} {cause:?}");
        assert!(text.contains(part), "{text}");
        assert!(!text.contains("secret"), "{text}");
    }
}
