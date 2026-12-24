pub mod common;

use crate::common::wire;
use cartel_core::defaults;
use dope::timer;
use dope_manifold::desk;

const LONG: timer::Span = timer::Span::ms(10_000);
const LOST: pg::Error = pg::Error::Fault(pg::Fault::Miss(desk::Miss::Lost));

#[derive(pg::Table)]
#[table("pg_stat_activity")]
pub struct Work {
    pub pid: i32,
}

#[pg::queries]
impl Work {
    fn tell(channel: &str, payload: &str) {
        "SELECT pg_notify($1, $2)"
    }

    fn many(channel: &str, count: i32) -> u64 {
        "SELECT pg_notify($1, i::text) FROM generate_series(1, $2) i"
    }

    fn all(count: i32) -> u64 {
        "SELECT pg_notify('room:' || i, 'again') FROM generate_series(1, $1) i"
    }

    fn listeners(word: &str, gone: i32) -> i64 {
        "SELECT count(*) FROM pg_stat_activity WHERE query LIKE $1 || '%' AND state = 'idle'
         AND pid <> $2 AND clock_timestamp() - state_change > '30 ms'"
    }

    fn kill() -> Vec<i32> {
        "SELECT pid FROM pg_stat_activity WHERE query ~ '^(UN)?LISTEN' AND pg_terminate_backend(pid)"
    }
}

#[dope_fiber::fiber]
async fn until(db: pg::Database<Work>, word: &str, gone: i32) -> Result<(), pg::Error> {
    for _ in 0..500 {
        use dope_fiber::time::sleep;
        if Work::listeners(word, gone).run(db).await? == 1 {
            return Ok(());
        }
        sleep(timer::Span::ms(10)).await;
    }
    panic!("no connection stands at {word}")
}

#[dope_fiber::fiber]
async fn after(news: &mut pg::Listener) -> Result<(usize, String), pg::Error> {
    let mut count = 0;
    loop {
        match news.next().timeout(LONG).await {
            Ok(note) => return Ok((count, note.payload.into())),
            Err(LOST) => count += 1,
            Err(error) => return Err(error),
        }
    }
}

struct News;

#[dope_fiber::service]
impl News {
    async fn serve(&mut self, both: (pg::Listen, pg::Database<Work>)) -> Result<(), pg::Error> {
        const NAME: &str = "Neue \"Aufträge\"";
        const SHORT: timer::Span = timer::Span::ms(30);
        const ROOMS: i32 = 300;
        let (listen, db) = both;
        let mut news = listen.listen(NAME).await?;
        Work::tell("elsewhere", "no").run(db).await?;
        Work::tell(NAME, "one").run(db).await?;
        Work::many(NAME, 100).run(db).await?;
        let note = news.next().timeout(LONG).await?;
        assert_eq!((note.channel, note.payload), (NAME, "one"));
        news.listen("second").await?;
        for n in 1..=100 {
            let note = news.next().timeout(LONG).await?;
            assert_eq!((note.channel, note.payload), (NAME, n.to_string().as_str()));
        }
        let end = news.next().timeout(SHORT).await;
        assert!(matches!(end, Err(pg::Error::Late(_))));
        let long = "ü".repeat(3_999);
        Work::tell("second", &long).run(db).await?;
        let note = news.next().timeout(LONG).into_owned().await?;
        assert_eq!((note.channel.as_str(), note.payload), ("second", long));

        let mut other = listen.listen("second").await?;
        for count in [3_000, 1_500] {
            Work::many("second", count).run(db).await?;
            for n in 1..=count {
                let note = news.next().timeout(LONG).await?;
                assert_eq!(note.payload, n.to_string());
            }
        }
        let (mut heard, mut missed) = (0, 0);
        while heard + missed < 4_500 {
            match other.next().timeout(LONG).await {
                Ok(_) => heard += 1,
                Err(pg::Error::Lagged(count)) => missed += count.get(),
                Err(error) => return Err(error),
            }
        }
        assert_eq!(heard + missed, 4_500);
        assert_ne!(missed, 0, "all are kept for who does not read");

        news.unlisten("second").await?;
        news.unlisten("second").await?;
        Work::tell("second", "").run(db).await?;
        assert_eq!(other.next().timeout(LONG).await?.payload, "");
        assert!(news.next().timeout(SHORT).await.is_err());
        for name in ["", "a\0b", &"x".repeat(64)] {
            use pg::value::Refused;
            assert!(matches!(
                news.listen(name).await,
                Err(pg::Error::Send(
                    Refused::Nul(1) | Refused::Room { spare: 63, .. }
                ))
            ));
        }
        drop(news);
        until(db, "UNLISTEN", 0).await?;

        for n in 1..=ROOMS {
            other.listen(&format!("room:{n}")).await?;
        }
        let [gone] = Work::kill().run(db).await?[..] else {
            panic!("more than one connection for all")
        };
        let end = other.next().timeout(LONG).await;
        assert!(matches!(&end, Err(error) if error.is_unavailable()));
        until(db, "LISTEN", gone).await?;
        Work::tell("second", "again").run(db).await?;
        assert_eq!(after(&mut other).await?, (1, "again".into()));
        Work::all(ROOMS).run(db).await?;
        for n in 1..=ROOMS {
            let note = other.next().timeout(LONG).await?;
            assert_eq!(note.channel, format!("room:{n}"));
        }
        let limit = timer::Span::ms(defaults::MESSAGE.get() + 200);
        let end = other.next().timeout(limit).await;
        assert!(
            matches!(end, Err(pg::Error::Late(_))),
            "silence has ended the connection"
        );
        Ok(())
    }
}

#[test]
fn news() -> Result<(), common::Error> {
    use crate::common::Cluster;
    use dope::native::Engine;
    use dope_fiber::Service as _;
    let server = Cluster::start("")?;
    let config = server.config();
    News.run::<Engine, (), 8>((&config, &config))
        .expect("worker")?;
    Ok(())
}

const ASK: &[u8] = b"Q\0\0\0\x0fLISTEN \"a\"\0";
const HEARD: &[u8] = b"C\0\0\0\x0bLISTEN\0Z\0\0\0\x05I";

fn ear(chunk: usize) -> common::Peer {
    let mut peer = common::Peer::new(chunk);
    peer.step(wire::HELLO, wire::READY);
    peer
}

#[dope_fiber::fiber]
async fn hears(peer: &mut common::Peer, listen: pg::Listen) -> Result<pg::Listener, pg::Error> {
    peer.step(ASK, HEARD);
    peer.answers(listen.listen("a")).await
}

struct Denied(common::Peer);

#[dope_fiber::service]
impl Denied {
    async fn serve(&mut self, listen: pg::Listen) {
        use crate::common::wire::IDLE;
        let peer = &mut self.0;
        let refusal = b"E\0\0\0\x0fC42501\0Mx\0\0".as_slice();
        peer.step(ASK, &[refusal, IDLE].concat());
        let why = peer.answers(listen.listen("a")).await.err();
        assert!(matches!(why, Some(pg::Error::Database(report)) if report.code() == "42501"));
        let next = hears(peer, listen).await;
        assert!(next.is_ok(), "the connection went with a refusal");
    }
}

#[test]
fn refused() {
    common::Play::listen(Denied(ear(65_536)));
}

struct Notice<'a>(common::Peer, &'a [u8]);

#[dope_fiber::service]
impl Notice<'_> {
    async fn serve(&mut self, listen: pg::Listen) -> Result<(u32, String), pg::Error> {
        let Self(peer, bytes) = self;
        let mut news = hears(peer, listen).await?;
        peer.step(b"", bytes);
        let next = news.next().timeout(timer::Span::ms(1_000));
        let note = peer.answers(next.into_owned()).await?;
        assert_eq!(note.channel, "a");
        Ok((note.pid, note.payload))
    }
}

#[test]
fn notice() {
    let hear = |bytes: &[u8]| common::Play::listen(Notice(ear(65_536), bytes));
    let body = b"\0\0\x01\x02a\0hello\0";
    let whole = common::Peer::frame(b'A', body);
    assert_eq!(hear(&whole), Ok((258, "hello".into())));
    let empty = common::Peer::frame(b'A', b"\0\0\0\x01a\0\0");
    assert_eq!(hear(&empty), Ok((1, String::new())));
    let cuts = (0..body.len()).map(|cut| common::Peer::frame(b'A', &body[..cut]));
    let others = [
        common::Peer::frame(b'A', b"\0\0\0\x01a\0\0x"),
        common::Peer::frame(b'A', b"\0\0\0\x01\xff\0\0"),
        b"A\0\x02\0\0".to_vec(),
        b"C\0\0\0\x0bLISTEN\0".to_vec(),
        b"X\0\0\0\x04".to_vec(),
    ];
    for wrong in cuts.chain(others) {
        assert_eq!(hear(&wrong), Err(LOST), "{}", wrong.escape_ascii());
    }
}

struct Pieces(common::Peer);

#[dope_fiber::service]
impl Pieces {
    async fn serve(&mut self, listen: pg::Listen) -> Result<(), pg::Error> {
        let peer = &mut self.0;
        let mut news = hears(peer, listen).await?;
        let words = (1..=40).map(|n: u32| n.to_string()).collect::<Vec<_>>();
        let note = |word: &String| {
            let body = [b"\0\0\0\x07a\0", word.as_bytes(), b"\0"].concat();
            common::Peer::frame(b'A', &body)
        };
        peer.step(b"", &words.iter().flat_map(note).collect::<Vec<_>>());
        let all = block! {
            for word in &words {
                assert_eq!(news.next().timeout(LONG).await?.payload, word);
            }
            Ok::<_, pg::Error>(())
        };
        peer.answers(all).await
    }
}

#[test]
fn pieces() -> Result<(), pg::Error> {
    for chunk in [1, 7, 64, 65_536] {
        common::Play::listen(Pieces(ear(chunk)))?;
    }
    Ok(())
}

struct Reset(common::Peer);

#[dope_fiber::service]
impl Reset {
    async fn serve(&mut self, listen: pg::Listen) -> Result<(), pg::Error> {
        use std::time::Instant;
        let peer = &mut self.0;
        let mut news = hears(peer, listen).await?;
        let begin = Instant::now();
        while timer::Span::from(begin.elapsed()) < timer::Span::ms(2_000) {
            peer.eof = true;
            peer.drive().await;
            peer.step(wire::HELLO, wire::READY);
            peer.step(ASK, b"");
            peer.drive().await;
        }
        let dials = peer.dials();
        assert!((2..10).contains(&dials), "{dials} dials in two seconds");
        peer.step(b"", HEARD);
        peer.step(b"", b"A\0\0\0\x0c\0\0\0\x01a\0x\0");
        let (_, heard) = peer.answers(after(&mut news)).await?;
        assert_eq!(heard, "x");
        Ok(())
    }
}

#[test]
fn reset() -> Result<(), pg::Error> {
    common::Play::listen(Reset(ear(65_536)))
}

struct Fatal(common::Peer);

#[dope_fiber::service]
impl Fatal {
    async fn serve(&mut self, listen: pg::Listen) -> Result<(), pg::Error> {
        let peer = &mut self.0;
        let mut news = hears(peer, listen).await?;
        let last = common::Peer::frame(b'E', b"SFATAL\0VFATAL\0C57P01\0Mx\0\0");
        peer.step(b"", &last);
        peer.step(wire::HELLO, wire::READY);
        peer.step(ASK, HEARD);
        let end = peer.answers(news.next().into_owned()).await;
        assert_eq!(end.err(), Some(LOST));
        assert_eq!(peer.dials(), 2);
        Ok(())
    }
}

#[test]
fn fatal() -> Result<(), pg::Error> {
    common::Play::listen(Fatal(ear(65_536)))
}

struct Dumb(common::Peer);

#[dope_fiber::service]
impl Dumb {
    async fn serve(&mut self, listen: pg::Listen) {
        let peer = &mut self.0;
        peer.step(ASK, b"");
        let short = listen.listen("a").timeout(timer::Span::ms(30));
        let end = peer.answers(short).await;
        assert!(matches!(end.err(), Some(pg::Error::Late(_))));
        let limit = timer::Span::ms(defaults::MESSAGE.get() + 5_000);
        let end = listen.listen("a").timeout(limit).await;
        assert_eq!(end.err(), Some(pg::Error::Fault(pg::Fault::Late)));
    }
}

#[test]
fn dumb() {
    common::Play::listen(Dumb(ear(65_536)));
}
