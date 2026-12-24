pub mod common;

use crate::common::wire;
use dope::timer;
use pg::login;
use std::{pin, task};

const HELLO: &[u8] = b"\0\0\0\x36\0\x03\0\0user\0user\0database\0user\0client_encoding\0UTF8\0\0";
const HEAD: &[u8] = b"p\0\0\0\x36SCRAM-SHA-256\0\0\0\0\x20n,,n=,r=";
const SALT: &str = "W22ZaJ0SNY7soEsUEjb6gQ==";
const BYTES: &[u8; 16] = b"\x5b\x6d\x99\x68\x9d\x12\x35\x8e\xec\xa0\x4b\x14\x12\x36\xfa\x81";

fn auth(kind: u8, text: &[u8]) -> Vec<u8> {
    common::Peer::frame(b'R', &[&[0, 0, 0, kind], text].concat())
}

/// the next message of the client, and in how many turns it came
struct Take<'a>(&'a mut common::Peer, Option<timer::Due>, Vec<u8>, u32);

impl<'a> From<&'a mut common::Peer> for Take<'a> {
    fn from(peer: &'a mut common::Peer) -> Self {
        Self(peer, None, Vec::new(), 0)
    }
}

impl dope_fiber::Op for Take<'_> {
    type Output = (Vec<u8>, u32);

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use dope::timer::Span;
        let Self(peer, end, bytes, turns) = self.get_mut();
        let now = turn.now();
        let end = end.get_or_insert_with(|| now.after(Span::ms(10_000)));
        assert!(!end.is_past(now), "nothing whole came: {bytes:?}");
        bytes.extend(peer.rest());
        *turns += 1;
        if let [_, a, b, c, d, rest @ ..] = bytes.as_slice()
            && rest.len() + 4 == u32::from_be_bytes([*a, *b, *c, *d]) as usize
        {
            use std::mem::take;
            return task::Poll::Ready((take(bytes), *turns));
        }
        turn.by(timer::Due::PAST);
        task::Poll::Pending
    }
}

/// the example of RFC 7677, section 3
#[test]
fn vector() {
    let said = "n=user,r=rOprNGfwEbeRWgbNEkqO,\
                r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,\
                c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
    let scram = common::Scram::new("pencil", BYTES, 4096);
    assert_eq!(
        scram.proof(said),
        "dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
    );
    assert_eq!(
        scram.sign(said),
        "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
    );
}

#[derive(Clone, Copy)]
struct Server<'a> {
    offer: &'a [u8],
    salt: &'a str,
    bytes: &'a [u8],
    count: u32,
}

const USUAL: Server<'_> = Server {
    offer: b"SCRAM-SHA-256\0\0",
    salt: SALT,
    bytes: BYTES,
    count: 4096,
};

struct Said {
    nonce: String,
    turns: u32,
    sign: String,
}

impl Server<'_> {
    #[dope_fiber::fiber]
    async fn nonce(&self, peer: &mut common::Peer) -> String {
        peer.step(HELLO, &auth(10, self.offer));
        peer.drive().await;
        let (first, _) = Take::from(peer).await;
        let nonce = first.strip_prefix(HEAD).expect("the first message");
        assert!(
            nonce.len() == 24
                && nonce
                    .iter()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
        );
        String::from_utf8(nonce.into()).expect("ASCII")
    }

    #[dope_fiber::fiber]
    async fn proof(&self, peer: &mut common::Peer) -> Said {
        let nonce = self.nonce(peer).await;
        let own = format!("r={nonce}%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0");
        let first = format!("{own},s={},i={}", self.salt, self.count);
        peer.step(b"", &auth(11, first.as_bytes()));
        peer.drive().await;
        let (last, turns) = Take::from(peer).await;
        let bare = format!("c=biws,{own}");
        let text = format!("n=,r={nonce},{first},{bare}");
        let scram = common::Scram::new("pencil", self.bytes, self.count);
        let wanted = format!("{bare},p={}", scram.proof(&text));
        assert_eq!(last, common::Peer::frame(b'p', wanted.as_bytes()));
        let sign = format!("v={}", scram.sign(&text));
        Said { nonce, turns, sign }
    }

    #[dope_fiber::fiber]
    async fn admit(&self, peer: &mut common::Peer) -> u32 {
        use crate::common::wire::READY;
        let said = self.proof(peer).await;
        let end = [&auth(12, said.sign.as_bytes()), READY].concat();
        peer.step(b"", &end);
        peer.prepare();
        peer.step(&common::Item::reads(1), wire::OK);
        peer.drive().await;
        said.turns
    }
}

const URL: &str = "postgres://user:pencil@127.0.0.1:1?sslmode=disable";

struct Right<'a>(common::Peer, Server<'a>);

#[dope_fiber::service]
impl Right<'_> {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let Self(peer, server) = self;
        let ask = common::Item::read().run(db).into_owned();
        let (rows, _) = (ask, server.admit(peer)).join().await;
        assert_eq!(rows.expect("let in"), ["x"]);
    }
}

#[test]
fn right() {
    let longest = "AAAA".repeat(239);
    for (chunk, server) in [
        (1, USUAL),
        (65536, USUAL),
        (
            65536,
            Server {
                offer: b"SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0",
                ..USUAL
            },
        ),
        (
            65536,
            Server {
                salt: &longest,
                bytes: &[0; 3 * 239],
                ..USUAL
            },
        ),
    ] {
        common::Play(1).at(URL, Right(common::Peer::new(chunk), server));
    }
}

#[derive(Clone, Copy, Debug)]
enum How {
    Whole,
    Cut(usize),
    Spoil(usize, u8),
}

#[derive(Clone, Copy, Debug)]
enum At {
    Offer,
    First,
    Last,
    Early,
    Twice,
}

struct Wrong<'a> {
    peer: common::Peer,
    at: At,
    text: &'a str,
    how: How,
}

impl Wrong<'_> {
    fn told(&self, kind: u8, word: &str) -> Vec<u8> {
        let mut text = self.text.replace("{}", word).into_bytes();
        match self.how {
            How::Whole => {}
            How::Cut(count) => text.truncate(count),
            How::Spoil(at, byte) => text[at] = byte,
        }
        auth(kind, &text)
    }

    #[dope_fiber::fiber]
    async fn talk(&mut self) {
        let last = match self.at {
            At::Offer => {
                self.peer.step(HELLO, &self.told(10, ""));
                return self.peer.drive().await;
            }
            At::First => {
                let nonce = USUAL.nonce(&mut self.peer).await;
                self.told(11, &nonce)
            }
            At::Early => {
                USUAL.nonce(&mut self.peer).await;
                self.told(12, "")
            }
            At::Last => {
                let said = USUAL.proof(&mut self.peer).await;
                self.told(12, &said.sign)
            }
            At::Twice => {
                let said = USUAL.proof(&mut self.peer).await;
                self.told(11, &said.nonce)
            }
        };
        self.peer.step(b"", &last);
        self.peer.drive().await;
    }
}

#[dope_fiber::service]
impl Wrong<'_> {
    async fn serve(&mut self, db: pg::Database<common::Item>) -> Option<login::Fault> {
        use std::time::Duration;
        let ask = common::Item::read().run(db).into_owned();
        let ask = ask.timeout(Duration::from_secs(9));
        let (end, ()) = (ask, self.talk()).join().await;
        let Err(pg::Error::Fault(pg::Fault::Denied(pg::Error::Login(fault)))) = end else {
            return None;
        };
        Some(*fault)
    }
}

fn wrong(at: At, text: &str, how: How) -> login::Fault {
    let peer = common::Peer::new(65536);
    let service = Wrong {
        peer,
        at,
        text,
        how,
    };
    let end = common::Play(1).at(URL, service);
    end.unwrap_or_else(|| panic!("{at:?} {text:?} {how:?} is taken"))
}

fn is_broken(fault: login::Fault) -> bool {
    matches!(fault, login::Fault::Broken(_))
}

#[test]
fn offers() {
    let offer = "SCRAM-SHA-256\0\0";
    for n in 0..offer.len() {
        assert!(is_broken(wrong(At::Offer, offer, How::Cut(n))), "{n}");
        let spoilt = wrong(At::Offer, offer, How::Spoil(n, b'!'));
        assert!(is_broken(spoilt), "{n}");
    }
    let name = login::Fault::Broken(login::Part::Name);
    for (offer, fault) in [
        ("PLAIN\0\0", login::Fault::Method),
        ("SCRAM-SHA-256-PLUS\0\0", login::Fault::Method),
        ("SCRAM-SHA-256\0\0\0", name),
        ("SCRAM-SHA-256\0???\0\0", name),
    ] {
        assert_eq!(wrong(At::Offer, offer, How::Whole), fault, "{offer:?}");
    }
}

#[test]
fn first() {
    let right = "r={}x,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
    for n in 0..right.len() + 22 {
        let fault = wrong(At::First, right, How::Cut(n));
        assert!(
            is_broken(fault) || matches!(fault, login::Fault::Rounds(..=409)),
            "{n} {fault:?}"
        );
        assert!(
            is_broken(wrong(At::First, right, How::Spoil(n, 0))),
            "{n} is spoilt"
        );
    }
    for text in [
        "r={},s=AA==,i=4096",
        "r={}x,s=,i=4096",
        "r={}x,s=AA==,i=04096",
        "r={}x,s=AA==,i=4096,m=must",
        "r={}x,s=AA==,i=4096,r=twice",
        "r={}x,s=AA==,i=4096,",
    ] {
        assert!(is_broken(wrong(At::First, text, How::Whole)), "{text}");
    }
    for count in [0, 4095, 100_001] {
        let text = format!("r={{}}x,s=AA==,i={count}");
        let fault = wrong(At::First, &text, How::Whole);
        assert_eq!(fault, login::Fault::Rounds(count));
    }
    let long = format!("r={{}}x,s={},i=4096", "AAAA".repeat(247));
    let fault = wrong(At::First, &long, How::Whole);
    assert_eq!(fault, login::Fault::Broken(login::Part::Length));
}

#[test]
fn last() {
    for n in 0..46 {
        assert!(is_broken(wrong(At::Last, "{}", How::Cut(n))), "{n}");
        let spoilt = wrong(At::Last, "{}", How::Spoil(n, b'!'));
        assert!(is_broken(spoilt), "{n} is spoilt");
    }
    let other = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";
    assert_eq!(wrong(At::Last, other, How::Whole), login::Fault::Signer);
    let refused = wrong(At::Last, "e=invalid-proof", How::Whole);
    assert_eq!(refused, login::Fault::Refused("invalid-proof"));
    assert!(refused.to_string().contains("invalid-proof"));
    let order = login::Fault::Order;
    assert_eq!(wrong(At::Early, other, How::Whole), order);
    assert_eq!(wrong(At::Twice, "r={}x,s=AA==,i=4096", How::Whole), order);
}

const LONG: u32 = 65_536;

struct Once(common::Peer);

#[dope_fiber::service]
impl Once {
    async fn serve(&mut self, db: pg::Database<common::Item>) -> [u32; 6] {
        let mut turns = [0; 6];
        let counts = [LONG, LONG + 1, LONG, 100_000, LONG + 1, LONG];
        for (count, turns) in counts.into_iter().zip(&mut turns) {
            let peer = &mut self.0;
            let server = block! {
                let turns = Server { count, ..USUAL }.admit(peer).await;
                peer.eof = true;
                peer.drive().await;
                turns
            };
            let ask = common::Item::read().run(db).into_owned();
            let (rows, found) = (ask, server).join().await;
            assert_eq!(rows.expect("let in"), ["x"]);
            *turns = found;
        }
        turns
    }
}

#[test]
fn once() {
    let turns = common::Play(1).at(URL, Once(common::Peer::new(65536)));
    let [one, two, again, long, late, gone] = turns;
    for count in [one, two, long, gone] {
        assert!(
            count > 20,
            "a key came at once that nobody keeps, {turns:?}"
        );
    }
    assert!(
        again < 5 && late < 5,
        "a kept key is computed again, {turns:?}"
    );
}

const MANY: usize = 40;

struct Flood([(common::Peer, Server<'static>); 5]);

#[dope_fiber::service]
impl Flood {
    async fn serve(&mut self, db: pg::Database<common::Item>) -> Vec<u32> {
        use dope_fiber::several::Either;
        let asks = [(); MANY].map(|()| common::Item::read().run(db).into_owned());
        let proofs = self.0.each_mut();
        let proofs = proofs.map(|(peer, server)| server.proof(peer));
        match proofs.join().select(asks.join()).await {
            Either::Left(all) => all.map(|said| said.turns).collect(),
            Either::Right(_) => panic!("nobody was let in"),
        }
    }
}

fn flood(salts: [(&'static str, &'static [u8]); 5]) -> Vec<u32> {
    use dope_fiber::Service as _;
    use dope_test::play::{Engine, Net};
    use std::{num::NonZeroU32, str::FromStr as _};
    let net = Net::new();
    let mut slot = 0;
    let peers = salts.map(|(salt, bytes)| {
        slot += 1;
        let count = LONG;
        let server = Server {
            salt,
            bytes,
            count,
            ..USUAL
        };
        (common::Peer::on(net.clone(), slot, 65536), server)
    });
    let Ok(mut config) = pg::Config::from_str(URL);
    config.max_connections = NonZeroU32::new(5);
    Flood(peers)
        .run::<Engine, (), MANY>(&config)
        .expect("worker")
}

#[test]
fn share() {
    let shared = flood([(SALT, BYTES); 5]);
    let apart = flood([
        ("AA==", b"\0"),
        ("AQ==", b"\x01"),
        ("Ag==", b"\x02"),
        ("Aw==", b"\x03"),
        ("BA==", b"\x04"),
    ]);
    let (least, most) = (shared.iter().min(), shared.iter().max());
    let (least, most) = (least.expect("five"), most.expect("five"));
    assert!(most - least < 5, "one key is computed for each, {shared:?}");
    let first = apart[..4].iter().max().expect("four");
    assert!(first + 20 < apart[4], "the fifth does not wait, {apart:?}");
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
        let name = config(&role, word).run(Name).expect(rule)?;
        assert_eq!(name, role, "{rule}");
    }
    let url = format!("postgres://p0:p%40ss@{peer}/postgres");
    let Ok(escaped) = pg::Config::from_str(&url);
    assert_eq!(escaped.run(Name).expect("let in")?, "p0");
    let Err(why) = config("p0", "wrong").run(Name) else {
        panic!("another password")
    };
    let why = why.to_string();
    assert!(
        why.starts_with("28P01: ") && !why.contains("wrong"),
        "{why}"
    );
    Ok(())
}

fn denied<T>(end: Result<T, pg::Error>) -> &'static pg::Error {
    match end {
        Err(pg::Error::Fault(pg::Fault::Denied(cause))) => cause,
        Err(error) => panic!("{error}"),
        Ok(_) => panic!("somebody was let in"),
    }
}

struct Start(common::Peer);

#[dope_fiber::service]
impl Start {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        for (response, text) in [
            (b"E\0\0\0\x0fC57P03\0Mx\0\0".as_slice(), "57P03"),
            (b"R\0\0\0\x08\0\0\0\x03", "SCRAM-SHA-256"),
            (b"E\0\0\0\x0fC42601\0Mx\0\0", "42601"),
            (b"Z\0\0\0\x05I", "message Z"),
            (b"R\0\0\0\x03", "length"),
            (b"R\0\x02\0\0", "longer than"),
            (b"R\0\0\0\x08\0\0\0\0K\0\0\0\x04", "key"),
        ] {
            peer.step(wire::HELLO, response);
            let cause = denied(peer.read(db).await).to_string();
            assert!(cause.contains(text), "{cause}");
        }
        peer.start();
        peer.step(&common::Item::reads(1), wire::OK);
        assert_eq!(peer.read(db).await.expect("let in"), ["x"]);
    }
}

#[test]
fn start() {
    common::Play(1).run(Start(common::Peer::new(1)));
}

struct Deny(common::Peer);

#[dope_fiber::service]
impl Deny {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        let ask = || common::Item::read().run(db).into_owned();
        for (response, code) in [
            (b"E\0\0\0\x0fC28P01\0Mx\0\0", "28P01"),
            (b"E\0\0\0\x0fC3D000\0Mx\0\0", "3D000"),
        ] {
            use std::ptr::eq;
            peer.step(wire::HELLO, response);
            let (one, two) = peer.answers((ask(), ask()).join()).await;
            peer.step(wire::HELLO, response);
            let next = peer.read(db).await;
            let [one, two, next] = [one, two, next].map(denied);
            assert!(eq(one, two) && eq(one, next), "one cause is kept twice");
            assert!(one.to_string().starts_with(code), "{one}");
        }
    }
}

#[test]
fn deny() {
    common::Play(1).run(Deny(common::Peer::new(256)));
}
