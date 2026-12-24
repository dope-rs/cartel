pub mod common;

use dope::native;
use dope_fiber::Service as _;
use dope_manifold::{desk, log};
use std::{num, str::FromStr as _};

const SHORT: std::time::Duration = std::time::Duration::from_millis(40);
const LONG: std::time::Duration = std::time::Duration::from_secs(10);
const LOST: redis::Error = redis::Error::Fault(redis::Fault::Miss(desk::Miss::Lost));

fn missed(count: u64) -> redis::Error {
    redis::Error::Lagged(num::NonZeroU64::new(count).expect("some"))
}

#[dope_fiber::fiber]
async fn after(news: &mut redis::Subscriber) -> Result<(usize, Vec<u8>), redis::Error> {
    let mut count = 0;
    loop {
        match news.next().timeout(LONG).await {
            Ok(message) => return Ok((count, message.payload.into())),
            Err(LOST) => count += 1,
            Err(error) => return Err(error),
        }
    }
}

#[dope_fiber::fiber]
async fn until(db: redis::Database, channel: &str, wanted: u64) -> Result<(), redis::Error> {
    for _ in 0..500 {
        let (_, count): (String, u64) = db.raw("PUBSUB", ["NUMSUB", channel]).await?;
        if count == wanted {
            return Ok(());
        }
        dope_fiber::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("{channel} has not {wanted} listeners")
}

struct News;

#[dope_fiber::service]
impl News {
    async fn serve(&mut self, both: (redis::PubSub, redis::Database)) -> Result<(), redis::Error> {
        use redis::Message;
        let (news, db) = both;
        let mut orders = news.subscribe("orders").await?;
        assert_eq!(db.publish("elsewhere", "no").await?, None);
        assert_eq!(db.publish("orders", "one").await?, num::NonZeroU64::new(1));
        for n in 1..=300_u64 {
            db.publish("orders", n).await?;
        }
        let one = Message {
            channel: b"orders".as_slice(),
            pattern: None,
            payload: b"one",
        };
        assert_eq!(orders.next().timeout(LONG).await?, one);
        orders.subscribe("stock").await?;
        for n in 1..=300 {
            let message = orders.next().timeout(LONG).await?;
            assert_eq!(message.payload, n.to_string().as_bytes());
        }
        assert_eq!(orders.next().timeout(SHORT).await, Err(redis::Error::Late));

        orders.psubscribe("st?ck").await?;
        db.publish("stock", &[0xff_u8, 0]).await?;
        for pattern in [None, Some(b"st?ck".to_vec())] {
            let message = orders.next().timeout(LONG).into_owned().await?;
            assert_eq!(message.channel, b"stock");
            assert_eq!((message.pattern, message.payload), (pattern, vec![0xff, 0]));
        }
        orders.punsubscribe("st?ck").await?;

        let big = vec![b'z'; 200_000];
        for payload in [big.repeat(6), big.clone(), vec![]] {
            db.publish("orders", &payload).await?;
        }
        assert_eq!(orders.next().timeout(LONG).await, Err(missed(1)));
        assert_eq!(orders.next().timeout(LONG).await?.payload, big);
        assert_eq!(orders.next().timeout(LONG).await?.payload, b"");

        orders.unsubscribe("orders").await?;
        orders.unsubscribe("orders").await?;
        assert_eq!(db.publish("orders", "nobody").await?, None);
        let held = db.connection().await?;
        let stream = Err(redis::Error::Stream);
        assert_eq!(db.raw::<()>("subscribe", ["a"]).await, stream);
        assert_eq!(held.raw::<()>("SUBSCRIBE", ["a"]).await, stream);
        let long = news.subscribe("x".repeat(5_000)).await;
        assert!(matches!(long, Err(redis::Error::Room { need: 5_000, .. })));

        for end in [
            orders.unsubscribe("x".repeat(5_000)).await,
            orders.punsubscribe("x".repeat(5_000)).await,
        ] {
            let (need, spare) = (5_000, 4_096);
            assert_eq!(end, Err(redis::Error::Room { need, spare }));
        }

        let mut other = news.psubscribe("*").await?;
        db.publish(&"c".repeat(2 << 20), "far").await?;
        db.publish("near", "by").await?;
        assert_eq!(other.next().timeout(LONG).await, Err(missed(1)));
        assert_eq!(other.next().timeout(LONG).await?.payload, b"by");
        assert_eq!(db.publish("stock", "both").await?, num::NonZeroU64::new(2));
        drop(other);
        for left in (0..100).rev() {
            if db.publish("elsewhere", "").await?.is_none() {
                break;
            }
            assert_ne!(left, 0, "nobody listens and the server does not know");
            dope_fiber::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(orders.next().timeout(LONG).await?.payload, b"both");

        let rule = ["SETUSER", "default", "resetchannels", "&orders"];
        db.raw::<()>("ACL", rule).await?;
        let refused = after(&mut orders).await;
        assert!(matches!(&refused, Err(redis::Error::Database(e)) if e.code() == "NOPERM"));
        let refused = orders.subscribe("secret").await;
        assert!(matches!(&refused, Err(redis::Error::Database(e)) if e.code() == "NOPERM"));
        orders.subscribe("orders").await?;
        db.publish("orders", "still").await?;
        assert_eq!(after(&mut orders).await?.1, b"still");
        let rule = ["SETUSER", "default", "allchannels"];
        db.raw::<()>("ACL", rule).await?;
        Ok(())
    }
}

struct Hall;

#[dope_fiber::service]
impl Hall {
    async fn serve(&mut self, both: (redis::PubSub, redis::Database)) -> Result<(), redis::Error> {
        const COUNT: usize = 1_000;
        let (news, db) = both;
        for is_one in [true, false] {
            let room = |n: usize| format!("room:{}", if is_one { 0 } else { n });
            let mut slow = news.most(16 << 10).subscribe(room(0)).await?;
            let mut all = Vec::new();
            for n in 0..COUNT {
                all.push(news.subscribe(room(n)).await?);
            }
            let held = db.connection().await?;
            let clients: String = held.raw("CLIENT", ["LIST", "TYPE", "pubsub"]).await?;
            assert_eq!(clients.lines().count(), 1, "one connection for all");
            let rooms: Vec<String> = db.most(1 << 20).raw("PUBSUB", ["CHANNELS"]).await?;
            assert_eq!(rooms.len(), if is_one { 1 } else { COUNT });

            for round in 1..=100_u64 {
                for n in 0..if is_one { 1 } else { COUNT.min(10) } {
                    db.publish(&room(n), round).await?;
                }
            }
            for (n, news) in all.iter_mut().enumerate() {
                let count = if is_one || n < 10 { 100 } else { 0 };
                for round in 1..=count {
                    let message = news.next().timeout(LONG).await?;
                    assert_eq!(message.channel, room(n).as_bytes());
                    assert_eq!(message.payload, round.to_string().as_bytes());
                }
            }
            let Err(redis::Error::Lagged(gone)) = slow.next().timeout(LONG).await else {
                panic!("a slow one hears how many he missed");
            };
            let gone = gone.get();
            assert!((35..=40).contains(&gone), "{gone} of 100");
            for round in gone + 1..=90 {
                let message = slow.next().timeout(LONG).await?;
                assert_eq!(message.payload, round.to_string().as_bytes());
            }

            let killed: u64 = held.raw("CLIENT", ["KILL", "TYPE", "pubsub"]).await?;
            assert_eq!(killed, 1);
            until(db, &room(0), 0).await?;
            until(db, &room(COUNT - 1), 1).await?;
            for n in 0..if is_one { 1 } else { COUNT } {
                assert_eq!(
                    db.publish(&room(n), "again").await?,
                    num::NonZeroU64::new(1)
                );
            }
            for news in &mut all {
                let (count, payload) = after(news).await?;
                assert!((1..=2).contains(&count), "{count} notices");
                assert_eq!(payload, b"again");
            }
            for round in 91..=100 {
                let message = slow.next().timeout(LONG).await?;
                assert_eq!(message.payload, round.to_string().as_bytes());
            }
            assert_eq!(slow.next().timeout(LONG).await, Err(LOST));
            assert_eq!(slow.next().timeout(LONG).await?.payload, b"again");

            all.truncate(1);
            until(db, &room(0), 1).await?;
            drop((all, slow));
            until(db, &room(0), 0).await?;
            let rooms: Vec<String> = db.raw("PUBSUB", ["CHANNELS"]).await?;
            assert!(rooms.is_empty(), "given up with the last: {rooms:?}");
        }
        Ok(())
    }
}

fn both<S>(service: S)
where
    S: dope_fiber::Service<
            Input = (redis::PubSub, redis::Database),
            Output = Result<(), redis::Error>,
        >,
{
    let server = common::Server::start(&[]).expect("Redis");
    let config = common::Server::config(server.port);
    service
        .run::<native::Engine, log::Stderr, 8>((&config, &config))
        .expect("worker")
        .expect("messages");
}

#[test]
fn news() {
    both(News);
}

#[test]
fn hall() {
    both(Hall);
}

struct Restart(Option<common::Server>);

#[dope_fiber::service]
impl Restart {
    async fn serve(&mut self, both: (redis::PubSub, redis::Database)) -> Result<(), redis::Error> {
        let (news, db) = both;
        let mut orders = news.subscribe("orders").await?;
        let port = self.0.take().expect("one").port;
        assert_eq!(orders.next().timeout(LONG).await, Err(LOST));
        assert_eq!(orders.next().timeout(SHORT).await, Err(redis::Error::Late));
        let end = news.subscribe("late").timeout(LONG).await.err();
        assert!(
            matches!(&end, Some(error) if error.is_unavailable()),
            "{end:?}"
        );

        self.0 = Some(common::Server::on(port, &[]).expect("Redis"));
        assert_eq!(orders.next().timeout(LONG).await, Err(LOST));
        let mut late = news.subscribe("late").timeout(LONG).await?;
        for (channel, news) in [("orders", &mut orders), ("late", &mut late)] {
            let count = db.publish(channel, channel).timeout(LONG).await?;
            assert_eq!(count, num::NonZeroU64::new(1));
            assert_eq!(news.next().timeout(LONG).await?.payload, channel.as_bytes());
        }
        Ok(())
    }
}

#[test]
fn restart() {
    let server = common::Server::start(&[]).expect("Redis");
    let config = common::Server::config(server.port);
    let service = Restart(Some(server));
    service
        .run::<native::Engine, log::Stderr, 8>((&config, &config))
        .expect("worker")
        .expect("messages");
}

struct Reset(common::Peer);

#[dope_fiber::service]
impl Reset {
    async fn serve(&mut self, news: redis::PubSub) -> Result<(), redis::Error> {
        use crate::common::Play;
        let peer = &self.0;
        let word = &Play::wire("SUBSCRIBE", &["a"]);
        let (orders, ()) = (news.subscribe("a"), peer.last(word, Play::DONE, 99))
            .join()
            .await;
        let mut orders = orders?;
        let hears = &mut orders;
        let quiet = block! {
            let hangs = block! {
                for _ in 0..10 {
                    peer.last(word, b"", 1).await;
                }
            };
            let (end, ()) = (after(hears), hangs).join().await;
            end
        };
        let quiet = quiet.timeout(std::time::Duration::from_secs(2)).await;
        let is_late = matches!(
            quiet,
            Err(redis::Error::Late | redis::Error::Unknown { .. })
        );
        assert!(is_late, "{quiet:?}");
        let dials = peer.dials();
        assert!((2..10).contains(&dials), "{dials} dials in two seconds");
        let again = b">3\r\n$7\r\nmessage\r\n$1\r\na\r\n$5\r\nagain\r\n";
        let serve = block! {
            peer.reply(word, Play::DONE, 99).await;
            peer.reply(b"", again, 99).await;
        };
        let (end, ()) = (after(&mut orders), serve).join().await;
        assert_eq!(end?.1, b"again");
        Ok(())
    }
}

#[test]
fn reset() {
    use crate::common::Told;
    use dope_test::play::Engine;
    use redis::Config;
    let Ok(config) = Config::from_str("redis://127.0.0.1");
    Reset(common::Peer::default())
        .run::<Engine, Told, 8>(&config)
        .expect("worker")
        .expect("messages");
    let told = Told::take();
    let ends = ["its listeners are told", " ms", "answers again"];
    let is_right = told.len() == 3 && told.iter().zip(ends).all(|(line, end)| line.ends_with(end));
    assert!(is_right, "{told:?}");
}

struct Mute;

#[dope_fiber::service]
impl Mute {
    async fn serve(&mut self, news: redis::PubSub) {
        let limit = std::time::Duration::from_millis(30);
        let end = news.subscribe("orders").timeout(limit).await;
        assert_eq!(end.err(), Some(redis::Error::Late));
    }
}

#[test]
fn mute() {
    use std::net::TcpListener;
    let door = TcpListener::bind(("127.0.0.1", 0)).expect("door");
    let port = door.local_addr().expect("address").port();
    let config = common::Server::config(port);
    Mute.run::<native::Engine, log::Stderr, 8>(&config)
        .expect("worker");
}

struct Silent;

#[dope_fiber::service]
impl Silent {
    async fn serve(&mut self, news: redis::PubSub) -> Result<(), redis::Error> {
        use dope_test::Ticks;
        let mut orders = news.subscribe("orders").await?;
        let before = Ticks::now().expect("Linux");
        let end = orders
            .next()
            .timeout(std::time::Duration::from_secs(12))
            .await;
        assert_eq!(end, Err(redis::Error::Late));
        let ticks = before.since().expect("Linux");
        assert!(ticks < 20, "a silent subscriber worked for {ticks} ticks");
        Ok(())
    }
}

#[test]
fn silent() {
    let server = common::Server::start(&[]).expect("Redis");
    let config = common::Server::config(server.port);
    Silent
        .run::<native::Engine, log::Stderr, 8>(&config)
        .expect("worker")
        .expect("silence");
}
