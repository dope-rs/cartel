//! the words of a listener's connection: how he is asked for, what a message is, and what is none

use dope_fiber::Service as _;
use std::{str::FromStr as _, time};

pub mod common;

const LONG: time::Duration = time::Duration::from_secs(10);
const LETTERS: [&str; 2] = ["x", "y"];

fn played<S>(service: S) -> S::Output
where
    S: dope_fiber::Service<Input = redis::PubSub>,
{
    use dope_test::play::Engine;
    use redis::Config;
    let Ok(config) = Config::from_str("redis://127.0.0.1");
    let end = service.run::<Engine, dope_test::Told, 8>(&config);
    end.expect("a worker")
}

#[dope_fiber::fiber]
async fn hears(peer: &common::Peer, news: redis::PubSub) -> Result<redis::Listener, redis::Error> {
    let word = common::Play::wire("SUBSCRIBE", &["a"]);
    let done = peer.reply(&word, common::Play::DONE, 7);
    (news.subscribe("a"), done).join().await.0
}

/// two messages of this size, so many bytes at a time
struct Pieces(common::Peer, usize, usize);

#[dope_fiber::service]
impl Pieces {
    async fn serve(&mut self, news: redis::PubSub) -> Result<(), redis::Error> {
        let Self(peer, size, chunk) = self;
        let (size, chunk) = (*size, *chunk);
        let mut orders = hears(peer, news).await?;
        let head = format!(">3\r\n$7\r\nmessage\r\n$1\r\na\r\n${size}\r\n");
        let all = LETTERS.map(|letter| head.clone() + &letter.repeat(size) + "\r\n");
        let all = all.concat();
        let hears = block! {
            for letter in LETTERS {
                let message = orders.next().await?;
                assert!(message.payload == letter.repeat(size).as_bytes());
            }
            Ok(())
        };
        let (end, ()) = (hears, peer.reply(b"", all.as_bytes(), chunk)).join().await;
        end
    }
}

/// a message comes whole or in parts, and its length has one digit or seven
#[test]
fn pieces() {
    for (size, chunk) in [
        (0, 1),
        (9, 1),
        (9, 7),
        (9, usize::MAX),
        (999_999, usize::MAX),
        (1_000_000, 9_999),
        (1_048_000, usize::MAX),
    ] {
        let end = played(Pieces(common::Peer::default(), size, chunk));
        assert_eq!(end, Ok(()), "{size} by {chunk}");
    }
}

struct Odd(common::Peer, &'static [u8]);

#[dope_fiber::service]
impl Odd {
    async fn serve(&mut self, news: redis::PubSub) -> Result<(), redis::Error> {
        let mut orders = hears(&self.0, news).await?;
        let says = self.0.reply(b"", self.1, 99);
        let next = orders.next().timeout(LONG).into_owned();
        (next, says).join().await.0.map(drop)
    }
}

/// what nobody has asked for, and what is no message, ends the connection
#[test]
fn odd() {
    for bytes in [
        b">3\r\n$9\r\nsubscribe\r\n$1\r\nb\r\n:1\r\n".as_slice(),
        b">3\r\n$11\r\nunsubscribe\r\n$1\r\na\r\n:0\r\n",
        b">3\r\n$10\r\npsubscribe\r\n$1\r\na\r\n:1\r\n",
        b">2\r\n$4\r\npong\r\n$0\r\n\r\n",
        b">1\r\n$5\r\nother\r\n",
        b"+PONG\r\n",
        b">3\r\n$7\r\nmessage\r\n$1\r\na\r\n$\r\n\r\n",
    ] {
        use dope_manifold::desk::Miss;
        use redis::Fault;
        let end = played(Odd(common::Peer::default(), bytes));
        let lost = redis::Error::Fault(Fault::Miss(Miss::Lost));
        assert_eq!(end, Err(lost), "{}", bytes.escape_ascii());
        let told = dope_test::Told::said();
        assert!(told.concat().contains("invalid Redis reply"), "{told:?}");
    }
}

struct Quiet(common::Peer);

#[dope_fiber::service]
impl Quiet {
    async fn serve(&mut self, news: redis::PubSub) -> Result<(), redis::Error> {
        use dope_fiber::time::sleep;
        use redis::defaults::SILENCE;
        let (peer, ping) = (&self.0, common::Play::PING);
        let mut orders = hears(peer, news).await?;
        for _ in 0..60 {
            peer.reply(ping, b"+PONG\r\n", 99).await;
        }
        assert_eq!(peer.dials(), 1);
        peer.reply(ping, b"", 99).await;
        sleep(SILENCE).await;
        assert!(orders.next().await.is_err_and(|end| end.is_away()));
        Ok(())
    }
}

/// a silent server is asked whether it lives, and one that does not answer is left
#[test]
fn quiet() {
    assert_eq!(played(Quiet(common::Peer::default())), Ok(()));
}

struct News;

#[dope_fiber::service]
impl News {
    async fn serve(&mut self, both: (redis::PubSub, redis::Database)) -> Result<(), redis::Error> {
        use std::num::NonZeroU64;
        let (news, db) = both;
        let mut orders = news.subscribe("orders").await?;
        assert_eq!(db.publish("orders", "one").await?, NonZeroU64::new(1));
        assert_eq!(orders.next().timeout(LONG).await?.payload, b"one");
        orders.subscribe("stock").await?;
        orders.psubscribe("st?ck").await?;
        db.publish("stock", &[0xff_u8, 0]).await?;
        for pattern in [None, Some(b"st?ck".to_vec())] {
            let message = orders.next().timeout(LONG).into_owned().await?;
            assert_eq!(message.channel, b"stock");
            assert_eq!((message.pattern, message.payload), (pattern, vec![0xff, 0]));
        }
        orders.punsubscribe("st?ck").await?;
        orders.unsubscribe("stock").await?;
        assert_eq!(db.publish("stock", "nobody").await?, None);
        // of one that is longer than his room he hears that it was
        for payload in [&vec![b'z'; 1_200_000][..], b"next"] {
            db.publish("orders", &payload).await?;
        }
        let missed = redis::Error::Lagged(NonZeroU64::MIN);
        assert_eq!(orders.next().timeout(LONG).await, Err(missed));
        assert_eq!(orders.next().timeout(LONG).await?.payload, b"next");
        let long = "x".repeat(5_000);
        for end in [
            news.subscribe(&long).await.map(drop),
            news.psubscribe(&long).await.map(drop),
            orders.subscribe(&long).await,
            orders.unsubscribe(&long).await,
            orders.punsubscribe(&long).await,
        ] {
            use redis::defaults::NAME;
            let (need, spare) = (5_000, NAME);
            assert_eq!(end, Err(redis::Error::Room { need, spare }));
        }
        let rule = ["SETUSER", "default", "resetchannels", "&orders"];
        db.raw::<()>("ACL", rule).await?;
        let end = orders.subscribe("secret").await;
        assert!(matches!(&end, Err(redis::Error::Database(e)) if e.code() == "NOPERM"));
        Ok(())
    }
}

#[test]
fn news() {
    use crate::common::Server;
    use dope::native::Engine;
    use dope_manifold::log::Stderr;
    let server = Server::start(&[]).expect("Redis");
    let config = Server::config(server.port);
    let end = News.run::<Engine, Stderr, 8>((&config, &config));
    assert_eq!(end.expect("a worker"), Ok(()));
}
