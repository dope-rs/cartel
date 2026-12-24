pub mod common;

use crate::common::wire;
use dope_manifold::desk;
use pg::defaults;

const LOST: pg::Error = pg::Error::Fault(pg::Fault::Miss(desk::Miss::Lost));
const COMMIT: &[u8] = b"Q\0\0\0\x0bCOMMIT\0";

fn said(tag: u8, severity: &str, code: &str) -> Vec<u8> {
    let body = format!("S{severity}\0V{severity}\0C{code}\0Mx\0RProcessInterrupts\0\0");
    common::Peer::frame(tag, body.as_bytes())
}

fn fatal() -> Vec<u8> {
    said(b'E', "FATAL", "57P01")
}

/// what the server said when it ended the session
fn code(fault: &pg::Fault) -> &str {
    match fault {
        pg::Fault::Denied(pg::Error::Database(report)) => report.code(),
        fault => panic!("{fault}"),
    }
}

fn ended<T>(end: Result<T, pg::Error>) {
    match end {
        Err(pg::Error::Fault(fault)) => assert_eq!(code(&fault), "57P01"),
        Err(error) => panic!("{error}"),
        Ok(_) => panic!("answered"),
    }
}

struct Rests(common::Peer);

#[dope_fiber::service]
impl Rests {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        let old = common::Peer::frame(b'E', b"SFATAL\0C57P05\0Mx\0\0");
        for (at, last) in [fatal(), said(b'E', "PANIC", "57P02"), old]
            .iter()
            .enumerate()
        {
            peer.start();
            peer.step(&common::Item::reads(1), &[wire::OK, last].concat());
            assert_eq!(peer.read(db).await.expect("before the end"), ["x"]);
            peer.drive().await;
            assert_eq!(peer.dials(), at + 1);
        }
    }
}

#[test]
fn rests() {
    common::Play(1).run(Rests(common::Peer::new(256)));
}

struct Front(common::Peer);

#[dope_fiber::service]
impl Front {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use crate::common::wire::ERROR;
        let (peer, last) = (&mut self.0, fatal());
        for (words, is_last) in [(ERROR, false), (&last, true)] {
            for is_done in [false, true] {
                let done = if is_done { wire::GONE } else { b"" };
                peer.start();
                peer.step(wire::PUT, &[wire::BOUND, done, words].concat());
                peer.eof = !is_last;
                match peer.put(db).await {
                    Err(pg::Error::Database(report)) if !is_last => {
                        assert_eq!(report.code(), "22012")
                    }
                    Err(pg::Error::Unknown {
                        why: Some(fault), ..
                    }) if is_last && is_done => {
                        assert_eq!(code(&fault), "57P01");
                    }
                    end if is_last && !is_done => ended(end),
                    end => panic!("{end:?}"),
                }
            }
        }
    }
}

#[test]
fn front() {
    common::Play(1).run(Front(common::Peer::new(256)));
}

struct Behind(common::Peer);

#[dope_fiber::service]
impl Behind {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use crate::common::wire::{FLOW, KEPT};
        let (peer, last) = (&mut self.0, fatal());
        let read = || common::Item::read().run(db).into_owned();
        let put = || common::Item::put().run(db).into_owned();
        peer.warm(db, common::Kind::Read).await;
        peer.warm(db, common::Kind::Put).await;

        peer.step(&common::Item::reads(3), &[wire::BOUND, &last].concat());
        peer.start();
        peer.step(&common::Item::reads(1).repeat(2), &wire::OK.repeat(2));
        let mut answers = peer.answers([(); 3].map(|()| read()).join()).await;
        ended(answers.next().expect("three"));
        for answer in answers {
            assert_eq!(answer.expect("asked again"), ["x"]);
        }

        peer.step(&[&common::Item::reads(1), wire::PUT].concat(), &last);
        peer.start();
        peer.step(wire::PUT, KEPT);
        let (one, two) = peer.answers((read(), put()).join()).await;
        ended(one);
        assert_eq!(two, Ok(1), "it was never read");

        let done = [wire::BOUND, wire::GONE, &last].concat();
        peer.step(&[wire::PUT, &common::Item::reads(1)].concat(), &done);
        peer.start();
        peer.step(&common::Item::reads(1), wire::OK);
        let (one, two) = peer.answers((put(), read()).join()).await;
        assert!(
            matches!(one, Err(pg::Error::Unknown { why: Some(fault), .. }) if code(&fault) == "57P01")
        );
        assert_eq!(two.expect("asked again"), ["x"]);

        peer.step(&[&common::Item::reads(1), wire::BEGIN].concat(), &last);
        peer.start();
        peer.step(wire::BEGIN, wire::OPEN);
        let (one, tx) = peer.answers((read(), db.begin()).join()).await;
        ended(one);
        peer.step(COMMIT, b"C\0\0\0\x0bCOMMIT\0Z\0\0\0\x05I");
        let end = peer.answers(tx.expect("begun again").commit()).await;
        assert_eq!(end, Ok(()));

        peer.step(&[&common::Item::reads(1), FLOW].concat(), &last);
        peer.start();
        peer.step(FLOW, wire::OK);
        let flow = block! {
            let mut rows = common::Item::flow().run(db);
            let one = rows.next().into_owned().await?;
            Ok::<_, pg::Error>((one, rows.next().into_owned().await?))
        };
        let (one, flow) = peer.answers((read(), flow).join()).await;
        ended(one);
        assert_eq!(flow, Ok((Some("x".into()), None)));
        assert_eq!(peer.dials(), 6);
    }
}

#[test]
fn behind() {
    common::Play(1).run(Behind(common::Peer::open(65536)));
}

struct Pooler(common::Peer);

#[dope_fiber::service]
impl Pooler {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        let read = || common::Item::read().run(db).into_owned();
        let put = || common::Item::put().run(db).into_owned();
        let last = common::Peer::frame(b'E', b"SFATAL\0C08P01\0Mserver conn crashed?\0\0");
        peer.start();
        peer.warm(db, common::Kind::Read).await;
        peer.warm(db, common::Kind::Put).await;
        peer.step(
            &[wire::PUT, wire::PUT, &common::Item::reads(1)].concat(),
            &last,
        );
        let (one, two, three) = peer.answers((put(), put(), read()).join()).await;
        for end in [one, two] {
            assert!(
                matches!(end, Err(pg::Error::Unknown { why: Some(fault), .. }) if code(&fault) == "08P01"),
                "what is written may have been done"
            );
        }
        assert!(matches!(three, Err(pg::Error::Fault(fault)) if code(&fault) == "08P01"));
        assert!(peer.rest().is_empty(), "it was asked once more");
        assert_eq!(peer.dials(), 1);
    }
}

#[test]
fn pooler() {
    common::Play(1).run(Pooler(common::Peer::new(65536)));
}

struct Half(common::Peer);

impl Half {
    #[dope_fiber::fiber]
    async fn server(peer: &mut common::Peer, whole: &[u8]) {
        let head = &whole[..defaults::QUESTION / 2];
        peer.step(&[wire::PUT, head].concat(), &fatal());
        peer.drive().await;
        assert!(peer.rest().len() < whole.len() - head.len());
        peer.start();
        peer.step(whole, wire::OK);
        peer.drive().await;
    }
}

#[dope_fiber::service]
impl Half {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        peer.warm(db, common::Kind::Put).await;
        let text = "x".repeat(5 * defaults::QUESTION);
        let whole = common::Item::longs(&text);
        let put = common::Item::put().run(db).into_owned();
        let long = common::Item::long(&text).run(db).into_owned();
        let (put, long, ()) = (put, long, Self::server(peer, &whole)).join().await;
        ended(put);
        assert_eq!(long.expect("from its first byte"), ["x"]);
    }
}

#[test]
fn half() {
    common::Play(1).run(Half(common::Peer::open(65536)));
}

struct Held(common::Peer);

#[dope_fiber::service]
impl Held {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        const POINT: &[u8] = b"Q\0\0\0\x11SAVEPOINT s1\0";
        const LEAVE: &[u8] = b"Q\0\0\0\x33ROLLBACK TO SAVEPOINT s1; RELEASE SAVEPOINT s1\0";
        let (peer, last) = (&mut self.0, fatal());
        peer.start();
        peer.step(wire::BEGIN, wire::OPEN);
        let tx = peer.answers(db.begin()).await.expect("begin");
        peer.step(b"", &last);
        peer.drive().await;
        ended(common::Item::read().run(&tx).into_owned().await);
        assert_eq!(tx.commit().await, Err(LOST));
        assert!(peer.rest().is_empty(), "it was asked once more");

        peer.start();
        peer.step(wire::BEGIN, wire::OPEN);
        let mut tx = peer.answers(db.begin()).await.expect("begin");
        peer.step(POINT, b"C\0\0\0\x0eSAVEPOINT\0Z\0\0\0\x05T");
        drop(peer.answers(tx.savepoint()).await.expect("savepoint"));
        peer.step(&[LEAVE, COMMIT].concat(), &last);
        ended(peer.answers(tx.commit()).await);
    }
}

#[test]
fn held() {
    common::Play(1).run(Held(common::Peer::new(256)));
}

struct Lives(common::Peer);

#[dope_fiber::service]
impl Lives {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use crate::common::wire::IDLE;
        let peer = &mut self.0;
        let raised = said(b'E', "ERROR", "57P01");
        peer.step(&common::Item::reads(1), &[&raised, IDLE].concat());
        let Err(pg::Error::Database(report)) = peer.read(db).await else {
            panic!("a function has raised this")
        };
        assert_eq!(report.code(), "57P01");
        assert!(!pg::Error::Database(report).is_away());
        let warned = said(b'N', "WARNING", "57P01");
        let (bound, rest) = wire::OK.split_at(wire::BOUND.len());
        peer.step(&common::Item::reads(1), &[bound, &warned, rest].concat());
        assert_eq!(peer.read(db).await.expect("only a warning"), ["x"]);
        assert_eq!(peer.dials(), 1);
    }
}

#[test]
fn lives() {
    common::Play(1).run(Lives(common::Peer::open(256)));
}

/// an answer finds no room here: a read may be asked again, of a write nobody knows
#[test]
fn room() {
    use dope::{Away, Unsure};
    use std::error::Error as _;
    let full = pg::Fault::Miss(desk::Miss::Full);
    let read = pg::Error::from(full);
    assert!(read.source().is_some_and(|cause| cause.is::<Away>()));
    let write = pg::Error::Unknown {
        name: "Item.put",
        why: Some(full),
    };
    assert!(write.source().is_some_and(|cause| cause.is::<Unsure>()));
}
