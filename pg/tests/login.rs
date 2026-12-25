//! a login by SCRAM: what a server may say to it, what it costs, and which letters a password has

use crate::common::post::ask;
use dope_fiber::several;
use std::{pin, task};

pub mod common;

const URL: &str = "postgres://user:pencil@127.0.0.1:1?sslmode=disable";
const HELLO: &[u8] = b"\0\0\0\x36\0\x03\0\0user\0user\0database\0user\0client_encoding\0UTF8\0\0";
const HEAD: &[u8] = b"p\0\0\0\x36SCRAM-SHA-256\0\0\0\0\x20n,,n=,r=";
const OFFER: &str = "SCRAM-SHA-256\0\0";
const FIRST: &str = "r={}x,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
const LAST: &str = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";

fn auth(kind: u8, text: &[u8]) -> Vec<u8> {
    common::Peer::frame(b'R', &[&[0, 0, 0, kind], text].concat())
}

/// the next message of the client, and in how many turns it came
struct Take<'a>(&'a mut common::Peer, Vec<u8>, u32);

impl dope_fiber::Op for Take<'_> {
    type Output = (Vec<u8>, u32);

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let Self(peer, bytes, turns) = self.get_mut();
        bytes.extend(peer.rest());
        *turns += 1;
        assert!(*turns < 100_000, "nothing whole came: {bytes:?}");
        if let [_, a, b, c, d, rest @ ..] = bytes.as_slice()
            && rest.len() + 4 == u32::from_be_bytes([*a, *b, *c, *d]) as usize
        {
            use std::mem::take;
            return task::Poll::Ready((take(bytes), *turns));
        }
        use dope::timer::Due;
        turn.by(Due::PAST);
        task::Poll::Pending
    }
}

/// says `text` where its client is so far
struct Server<'a> {
    peer: common::Peer,
    at: &'a str,
    text: &'a [u8],
}

impl Server<'_> {
    /// the nonce of the client, once he has the offer
    #[dope_fiber::fiber]
    async fn nonce(peer: &mut common::Peer) -> String {
        peer.step(HELLO, &auth(10, OFFER.as_bytes()));
        peer.drive().await;
        let (first, _) = Take(peer, Vec::new(), 0).await;
        let nonce = first.strip_prefix(HEAD).expect("the first message");
        let is_known = |b: &u8| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/');
        assert!(nonce.len() == 24 && nonce.iter().all(is_known));
        String::from_utf8(nonce.into()).expect("ASCII")
    }

    /// in how many turns he had his proof
    #[dope_fiber::fiber]
    async fn proof(peer: &mut common::Peer, salt: &str, count: u32) -> u32 {
        let nonce = Self::nonce(peer).await;
        let first = format!("r={nonce}x,s={salt},i={count}");
        peer.step(b"", &auth(11, first.as_bytes()));
        peer.drive().await;
        Take(peer, Vec::new(), 0).await.1
    }

    #[dope_fiber::fiber]
    async fn talk(&mut self) {
        use dope::timer::Span;
        use dope_fiber::time::sleep;
        let peer = &mut self.peer;
        match self.at {
            "offer" | "bound" => peer.step(HELLO, &auth(10, self.text)),
            "trust" => peer.step(HELLO, &auth(0, b"")),
            "early" => {
                Self::nonce(peer).await;
                peer.step(b"", &auth(12, self.text));
            }
            "first" => {
                let nonce = Self::nonce(peer).await;
                let own = nonce.as_bytes();
                let at = self.text.windows(2).position(|two| two == b"{}");
                let text = match at {
                    Some(at) => [&self.text[..at], own, &self.text[at + 2..]].concat(),
                    None => self.text.to_vec(),
                };
                peer.step(b"", &auth(11, &text));
            }
            at => {
                Self::proof(peer, "AA==", 4096).await;
                let kind = if at == "twice" { 11 } else { 12 };
                peer.step(b"", &auth(kind, self.text));
            }
        }
        peer.drive().await;
        sleep(Span::ms(1_000)).await;
    }
}

#[dope_fiber::service]
impl Server<'_> {
    async fn serve(&mut self, db: pg::Database<ask::Ask>) -> String {
        let one = ask::Ask::read(0).run(db).into_owned();
        match one.select(self.talk()).await {
            several::Either::Left(Err(error)) => error.to_string(),
            several::Either::Left(Ok(_)) => "let in".into(),
            several::Either::Right(()) => "asked for more".into(),
        }
    }
}

fn told(at: &str, text: &[u8]) -> String {
    let server = Server {
        peer: common::Peer::new(65_536),
        at,
        text,
    };
    let more = match at {
        "bound" | "trust" => "&channel_binding=require",
        _ => "",
    };
    common::Play(1).at(&format!("{URL}{more}"), server)
}

#[test]
fn lines() {
    let wrong = include_str!("login.txt").lines().filter_map(|line| {
        let mut parts = line.splitn(3, " | ");
        let [at, text, want] = [(); 3].map(|()| parts.next().expect("three parts"));
        // with a salt of so many letters the message has 1,020 bytes beside what follows our nonce
        let long = text
            .replace("\\0", "\0")
            .replace("{246}", &"AAAA".repeat(246));
        let got = told(at, long.as_bytes());
        (got != want).then(|| format!("{at} | {text} | {got}"))
    });
    let wrong = wrong.collect::<Vec<_>>();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// a message that is right, cut anywhere or with one byte that cannot stand there, is refused for that
#[test]
fn every() {
    for (at, text, bad) in [
        ("offer", OFFER, b'!'),
        ("first", FIRST, 0),
        ("last", LAST, b'!'),
    ] {
        for n in 0..text.len() {
            // the server writes what stands for our nonce, and a count may have fewer digits
            let is_nonce = at == "first" && text[..n].ends_with('{');
            let cut = told(at, &text.as_bytes()[..n]);
            let is_told = cut.starts_with("the server breaks SCRAM: ")
                || cut.starts_with("set SCRAM iterations");
            assert!(is_told, "{at} cut at {n}: {cut}");
            let mut spoilt = text.as_bytes().to_vec();
            spoilt[n] = bad;
            let spoilt = told(at, &spoilt);
            let is_told = spoilt.starts_with("the server breaks SCRAM: ");
            assert!(is_told || is_nonce, "{at} spoilt at {n}: {spoilt}");
        }
    }
}

const LONG: u32 = 65_536;

struct Once(common::Peer);

#[dope_fiber::service]
impl Once {
    async fn serve(&mut self, db: pg::Database<ask::Ask>) -> [u32; 6] {
        let mut turns = [0; 6];
        let counts = [LONG, LONG + 1, LONG, 100_000, LONG + 1, LONG];
        for (count, turns) in counts.into_iter().zip(&mut turns) {
            let peer = &mut self.0;
            let server = block! {
                let turns = Server::proof(peer, "AA==", count).await;
                peer.eof = true;
                peer.drive().await;
                turns
            };
            let one = ask::Ask::read(0).run(db).into_owned();
            let (end, found) = (one, server).join().await;
            assert!(end.is_err());
            *turns = found;
        }
        turns
    }
}

/// the last two keys are kept
#[test]
fn once() {
    let turns = common::Play(1).at(URL, Once(common::Peer::new(65536)));
    let [one, two, again, long, late, gone] = turns;
    assert!(
        [one, two, long, gone].iter().all(|count| *count > 20),
        "{turns:?}"
    );
    assert!(again < 5 && late < 5, "{turns:?}");
}

const MANY: usize = 40;

struct Flood([(common::Peer, &'static str); 5]);

#[dope_fiber::service]
impl Flood {
    async fn serve(&mut self, db: pg::Database<ask::Ask>) -> Vec<u32> {
        let asks = [(); MANY].map(|()| ask::Ask::read(0).run(db).into_owned());
        let proofs = self.0.each_mut();
        let proofs = proofs.map(|(peer, salt)| Server::proof(peer, salt, LONG));
        match proofs.join().select(asks.join()).await {
            several::Either::Left(all) => all.collect(),
            several::Either::Right(_) => panic!("nobody was let in"),
        }
    }
}

fn flood(salts: [&'static str; 5]) -> Vec<u32> {
    use dope_fiber::Service as _;
    use dope_test::play::{Engine, Net};
    use std::{num::NonZeroU32, str::FromStr as _};
    let net = Net::new();
    let mut slot = 0;
    let peers = salts.map(|salt| {
        slot += 1;
        (common::Peer::on(net.clone(), slot, 65536), salt)
    });
    let Ok(mut config) = pg::Config::from_str(URL);
    config.max_connections = NonZeroU32::new(5);
    Flood(peers)
        .run::<Engine, (), MANY>(&config)
        .expect("worker")
}

/// one key is computed for all who have its salt, and four at a time
#[test]
fn share() {
    let shared = flood(["AA=="; 5]);
    let apart = flood(["AA==", "AQ==", "Ag==", "Aw==", "BA=="]);
    let (least, most) = (shared.iter().min(), shared.iter().max());
    let (least, most) = (least.expect("five"), most.expect("five"));
    assert!(most - least < 5, "{shared:?}");
    let first = apart[..4].iter().max().expect("four");
    assert!(first + 20 < apart[4], "{apart:?}");
}

#[derive(pg::Table)]
#[table("pg_roles")]
pub struct Role {
    pub oid: i32,
}

#[pg::queries]
impl Role {
    fn name() -> String {
        "SELECT current_user::text"
    }
}

struct Name;

#[dope_fiber::service]
impl Name {
    async fn serve(&mut self, db: pg::Database<Role>) -> Result<String, pg::Error> {
        Role::name().run(db).await
    }
}

#[test]
fn letters() -> Result<(), common::Error> {
    use crate::common::Cluster;
    use dope_dns::Target;
    use std::{fmt::Write as _, num::NonZeroU16, str::FromStr as _};
    // SASLprep of RFC 4013, the numbers are tables of RFC 3454
    let words = [
        ("ASCII, no rule", "p@ss"),
        ("B.1, mapped to nothing", "I\u{ad}X"),
        ("B.1, and nothing is left", "\u{ad}"),
        ("C.1.2, mapped to a space", "a\u{a0}\u{2168}"),
        ("NFKC, two letters are one", "\u{0627}\u{0653}"),
        ("NFKC, another letter", "\u{aa}"),
        ("C.2.1, a control", "\u{2168}\u{7}"),
        ("C.2.2, a control beyond ASCII", "\u{2168}\u{80}"),
        ("C.3, private", "\u{2168}\u{e000}"),
        ("C.4, no letter", "\u{2168}\u{fdd0}"),
        ("C.6, not for plain text", "\u{2168}\u{fffd}"),
        ("C.7, a description", "\u{2168}\u{2ff0}"),
        ("C.8, deprecated", "\u{2168}\u{0340}"),
        ("C.9, a tag", "\u{2168}\u{e0001}"),
        ("A.1, not assigned", "\u{2168}\u{0221}"),
        ("from the right, first and last", "\u{0627}\u{a0}\u{0627}"),
        ("from the right, not first", "\u{a0}\u{0627}"),
        (
            "from the right, and one from the left",
            "\u{0627}\u{aa}\u{0627}",
        ),
    ];
    let mut roles = String::new();
    for (i, (_, word)) in words.iter().enumerate() {
        write!(roles, "CREATE ROLE p{i} LOGIN PASSWORD '{word}';").expect("a string");
    }
    let server = Cluster::start(&roles)?;
    let peer = Target::parse("127.0.0.1", NonZeroU16::new(server.port)).expect("an address");
    let config = |role: &str, word: &str| {
        let base = Some("postgres".into());
        pg::Config::new(peer.clone(), role.into(), String::from(word).into(), base)
    };
    for (i, (rule, word)) in words.into_iter().enumerate() {
        let role = format!("p{i}");
        let name = config(&role, word).run(Name).expect(rule);
        assert_eq!(name, role, "{rule}");
    }
    let url = format!("postgres://p0:p%40ss@{peer}/postgres");
    let Ok(escaped) = pg::Config::from_str(&url);
    assert_eq!(escaped.run(Name).expect("let in"), "p0");
    let Err(why) = config("p0", "wrong").run(Name) else {
        panic!("another password")
    };
    let why = format!("{why:?}");
    assert!(
        why.starts_with("28P01: ") && !why.contains("wrong"),
        "{why}"
    );
    Ok(())
}
