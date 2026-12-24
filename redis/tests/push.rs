pub mod common;

use dope_fiber::Service as _;
use dope_manifold::log;
use dope_test::play;
use std::{pin, str::FromStr as _, task, time};

const SHORT: time::Duration = time::Duration::from_millis(40);

struct After(u32);

impl dope_fiber::Op for After {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        use dope::timer::Span;
        let Some(left) = self.0.checked_sub(1) else {
            return task::Poll::Ready(());
        };
        self.0 = left;
        turn.by(turn.now().after(Span::ZERO));
        task::Poll::Pending
    }
}

struct Dropped {
    peer: common::Peer,
    chunk: usize,
    steps: u32,
}

#[dope_fiber::service]
impl Dropped {
    async fn serve(&mut self, news: redis::PubSub) -> Result<(), redis::Error> {
        const COUNT: u32 = 40;
        let (peer, chunk, steps) = (&self.peer, self.chunk, self.steps);
        let word = common::Play::wire("SUBSCRIBE", &["a"]);
        let (orders, ()) = (
            news.subscribe("a"),
            peer.reply(&word, common::Play::DONE, chunk),
        )
            .join()
            .await;
        let mut orders = orders?;
        let text = |n: u32| {
            let size = n.to_string().len();
            format!(">3\r\n$7\r\nmessage\r\n$1\r\na\r\n${size}\r\n{n}\r\n")
        };
        let all: String = (1..=COUNT).map(text).collect();
        let hears = block! {
            use dope_fiber::several;
            let mut heard = 0;
            let mut turns = 0;
            while heard < COUNT {
                turns += 1;
                let wait = After(turns % steps);
                let next = orders.next().into_owned();
                let end = if turns % 2 == 0 {
                    match next.select(wait).await {
                        several::Either::Left(end) => Some(end),
                        several::Either::Right(()) => None,
                    }
                } else {
                    match wait.select(next).await {
                        several::Either::Left(()) => None,
                        several::Either::Right(end) => Some(end),
                    }
                };
                if let Some(message) = end.transpose()? {
                    heard += 1;
                    assert_eq!(message.payload, heard.to_string().as_bytes());
                }
            }
            Ok::<u32, redis::Error>(turns)
        };
        let (turns, ()) = (hears, peer.reply(b"", all.as_bytes(), chunk)).join().await;
        assert!(turns? > COUNT, "the other side has won too");
        Ok(())
    }
}

#[test]
fn dropped() {
    let Ok(config) = redis::Config::from_str("redis://127.0.0.1");
    for (chunk, steps) in [1, 7, 64, usize::MAX]
        .into_iter()
        .flat_map(|chunk| (2..8).map(move |steps| (chunk, steps)))
    {
        let peer = common::Peer::default();
        let service = Dropped { peer, chunk, steps };
        service
            .run::<play::Engine, log::Stderr, 8>(&config)
            .expect("worker")
            .expect("messages");
    }
}

struct Odd(common::Peer, &'static [u8]);

#[dope_fiber::service]
impl Odd {
    async fn serve(&mut self, news: redis::PubSub) -> Result<(), redis::Error> {
        let word = common::Play::wire("SUBSCRIBE", &["a"]);
        let (peer, bytes) = (&self.0, self.1);
        if bytes.starts_with(b">3\r\n$7\r\nmessage") {
            let (orders, ()) = (
                news.subscribe("a"),
                peer.reply(&word, common::Play::DONE, 99),
            )
                .join()
                .await;
            let mut orders = orders?;
            let (end, ()) = (
                orders.next().timeout(SHORT).into_owned(),
                peer.reply(b"", bytes, 99),
            )
                .join()
                .await;
            end.map(drop)
        } else {
            let (end, ()) = (
                news.subscribe("a").timeout(SHORT),
                peer.reply(&word, bytes, 99),
            )
                .join()
                .await;
            end.map(drop)
        }
    }
}

#[test]
fn odd() {
    let Ok(config) = redis::Config::from_str("redis://127.0.0.1");
    for bytes in [
        b">3\r\n$9\r\nsubscribe\r\n$1\r\nb\r\n:1\r\n".as_slice(),
        b">3\r\n$11\r\nunsubscribe\r\n$1\r\na\r\n:0\r\n",
        b">3\r\n$10\r\npsubscribe\r\n$1\r\na\r\n:1\r\n",
        b">2\r\n$4\r\npong\r\n$0\r\n\r\n",
        b">1\r\n$5\r\nother\r\n",
        b">3\r\n$7\r\nmessage\r\n$1\r\na\r\n$\r\n\r\n",
    ] {
        let service = Odd(common::Peer::default(), bytes);
        let end = service.run::<play::Engine, log::Stderr, 8>(&config);
        let end = end.expect("worker");
        assert!(end.is_err(), "{:?} is taken", bytes.escape_ascii());
    }
}

struct Large {
    peer: common::Peer,
    size: usize,
    chunk: usize,
}

#[dope_fiber::service]
impl Large {
    async fn serve(&mut self, news: redis::PubSub) -> Result<(), redis::Error> {
        let (peer, size, chunk) = (&self.peer, self.size, self.chunk);
        let word = common::Play::wire("SUBSCRIBE", &["a"]);
        let (orders, ()) = (
            news.subscribe("a"),
            peer.reply(&word, common::Play::DONE, 99),
        )
            .join()
            .await;
        let mut orders = orders?;
        let texts = ["x", "y"].map(|letter| letter.repeat(size));
        let head = format!(">3\r\n$7\r\nmessage\r\n$1\r\na\r\n${size}\r\n");
        let all: String = texts
            .iter()
            .flat_map(|text| [&head, text, "\r\n"])
            .collect();
        let hears = block! {
            for text in &texts {
                let message = orders.next().await?;
                assert!(message.payload == text.as_bytes(), "{size} by {chunk}");
            }
            Ok(())
        };
        let (end, ()) = (hears, peer.reply(b"", all.as_bytes(), chunk)).join().await;
        end
    }
}

/// two messages in one piece and in many, their length in one digit and in seven
#[test]
fn large() {
    let Ok(config) = redis::Config::from_str("redis://127.0.0.1");
    for (size, chunk) in [
        (9, 99),
        (999_999, usize::MAX),
        (1_000_000, usize::MAX),
        (1_000_000, 9_999),
        (1_048_000, usize::MAX),
    ] {
        let peer = common::Peer::default();
        let service = Large { peer, size, chunk };
        service
            .run::<play::Engine, log::Stderr, 8>(&config)
            .expect("worker")
            .expect("messages");
    }
}
