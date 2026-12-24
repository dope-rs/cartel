pub mod common;

use crate::common::wire;
use dope::timer;
use dope_fiber::{several, time};
use dope_manifold::desk;
use pg::defaults;

const LOST: pg::Fault = pg::Fault::Miss(desk::Miss::Lost);
const STALE: &[u8] = b"E\0\0\0\x26C0A000\0Mx\0RRevalidateCachedQuery\0\0";

struct Batch(common::Peer);

#[dope_fiber::service]
impl Batch {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        peer.warm(db, common::Kind::Read).await;
        let told = b"abcd".map(common::Item::part).concat();
        peer.step(&common::Item::reads(8), &[&told, wire::ERROR].concat());
        peer.step(b"", wire::IDLE);
        let alone = b"fgh".map(|text| [&common::Item::part(text), wire::IDLE].concat());
        peer.step(&common::Item::reads(1).repeat(3), &alone.concat());
        let calls = [(); 8].map(|()| common::Item::read().run(db).into_owned());
        let answers = peer.answers(calls.join()).await;
        for (answer, text) in answers.zip(["a", "b", "c", "d", "", "f", "g", "h"]) {
            match answer {
                Ok(rows) => assert_eq!(rows, [text]),
                Err(pg::Error::Database(report)) => {
                    assert_eq!((report.code(), text), ("22012", ""))
                }
                Err(error) => panic!("{text}: {error}"),
            }
        }
    }
}

#[test]
fn whole() {
    common::Play(1).run(Batch(common::Peer::open(usize::MAX)));
}

#[test]
fn bytewise() {
    common::Play(1).run(Batch(common::Peer::open(1)));
}

struct Pieces(common::Peer);

#[dope_fiber::service]
impl Pieces {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        peer.warm(db, common::Kind::Read).await;
        let row = [b"D\0\0\x10\x0a\0\x01\0\0\x10\0".as_slice(), &[b'x'; 4096]].concat();
        let done = b"C\0\0\0\x0eSELECT 14\0";
        let rows = row.repeat(13);
        let answer = [wire::BOUND, &rows, b"N\0\0\0\x05\0", &row, done].concat();
        for _ in 0..3 {
            let two = [&answer, &answer, wire::IDLE].concat();
            peer.step(&common::Item::reads(2), &two);
            let pair = [(); 2].map(|()| common::Item::read().run(db).into_owned());
            for answer in peer.answers(pair.join()).await {
                let rows = answer.expect("fourteen rows");
                assert_eq!(rows.len(), 14);
                assert!(rows.iter().all(|row| *row == "x".repeat(4096)));
            }
        }
    }
}

#[test]
fn pieces() {
    common::Play(1).run(Pieces(common::Peer::open(5000)));
}

struct Commit(common::Peer);

#[dope_fiber::service]
impl Commit {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        let late = [wire::BOUND, wire::GONE, wire::ERROR, wire::IDLE].concat();
        peer.step(wire::PUT, &late);
        let one = peer.put(db).await;
        assert!(matches!(one, Err(pg::Error::Database(report)) if report.code() == "22012"));
        peer.warm(db, common::Kind::Read).await;
        let told = common::Item::part(b'x').repeat(3);
        let late = [&told, wire::ERROR, wire::IDLE].concat();
        peer.step(&common::Item::reads(3), &late);
        let three = [(); 3].map(|()| common::Item::read().run(db).into_owned());
        for answer in peer.answers(three.join()).await {
            assert_eq!(answer.expect("told before the error"), ["x"]);
        }
    }
}

#[test]
fn commit() {
    common::Play(1).run(Commit(common::Peer::open(1)));
}

struct Many(common::Peer);

#[dope_fiber::service]
impl Many {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use crate::common::wire::{ONE, READ, SYNC};
        use std::cell::Cell;
        let peer = &mut self.0;
        peer.warm(db, common::Kind::Read).await;
        peer.warm(db, common::Kind::One).await;
        let first = [wire::BOUND, wire::ROW, wire::DONE, wire::BOUND, wire::ROW];
        let rows = [&wire::ROW.repeat(30_000), wire::DONE].concat();
        let sent = [ONE, ONE, READ, SYNC].concat();
        peer.step(&sent, &first.concat());
        peer.step(b"", wire::ROW);
        let is_told = &Cell::new(false);
        let early = block! {
            let end = common::Item::one().run(db).into_owned().await;
            assert_eq!(end, Err(pg::Error::Many));
            is_told.set(true);
        };
        let end = block! {
            peer.drive().await;
            time::sleep(timer::Span::ms(50)).await;
            assert!(is_told.get(), "two rows are not enough to know it");
            peer.step(b"", &rows);
            peer.step(b"", wire::OK);
            peer.drive().await;
        };
        let one = common::Item::one().run(db).into_owned();
        let read = common::Item::read().run(db).into_owned();
        let (one, (), read, ()) = (one, early, read, end).join().await;
        assert_eq!(one.expect("one"), "x");
        assert_eq!(read.expect("read"), ["x"]);
    }
}

#[test]
fn many() {
    common::Play(1).run(Many(common::Peer::open(65536)));
}

struct Slow(common::Peer);

#[dope_fiber::service]
impl Slow {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use cartel_core::defaults::MESSAGE;
        let peer = &mut self.0;
        peer.step(&common::Item::reads(1), wire::BOUND);
        let late = block! {
            peer.drive().await;
            time::sleep(timer::Span::ms(MESSAGE.get() + 200)).await;
            peer.step(b"", &wire::OK[wire::BOUND.len()..]);
            peer.drive().await;
        };
        let ask = common::Item::read().run(db).into_owned();
        let (answer, ()) = (ask, late).join().await;
        assert_eq!(answer.expect("late"), ["x"]);
    }
}

#[test]
fn slow() {
    common::Play(1).run(Slow(common::Peer::open(256)));
}

struct Slowly(common::Peer);

#[dope_fiber::service]
impl Slowly {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        let rows = wire::ROW.repeat(30_000);
        let told = [wire::BOUND, &rows, wire::DONE, wire::IDLE].concat();
        peer.step(wire::FLOW, &told);
        let read = block! {
            let mut rows = common::Item::flow().run(db);
            let mut count = 0;
            while let Some(text) = rows.next().await? {
                assert_eq!(text, "x");
                if count == 0 {
                    time::sleep(timer::Span::ms(100)).await;
                }
                count += 1;
            }
            Ok::<_, pg::Error>(count)
        };
        assert_eq!(peer.answers(read).await, Ok(30_000));
    }
}

#[test]
fn slowly() {
    common::Play(1).run(Slowly(common::Peer::open(65536)));
}

struct Full(common::Peer);

#[dope_fiber::service]
impl Full {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        const MOST: u32 = <common::Item as pg::Catalog>::MOST;
        let peer = &mut self.0;
        let count = MOST as usize / wire::ROW.len() + 1;
        let rows = wire::ROW.repeat(count);
        let told = [wire::BOUND, &rows, wire::ERROR, wire::IDLE].concat();
        peer.step(wire::FLOW, &told);
        let mut rows = common::Item::flow().run(db);
        let reader = block! {
            for at in 0..count {
                if at == 1 {
                    time::sleep(timer::Span::ms(50)).await;
                }
                assert_eq!(rows.next().into_owned().await, Ok(Some("x".into())), "{at}");
            }
            rows.next().into_owned().await
        };
        let end = peer.answers(reader).await;
        assert!(matches!(end, Err(pg::Error::Database(report)) if report.code() == "22012"));
    }
}

#[test]
fn full() {
    common::Play(1).run(Full(common::Peer::open(65536)));
}

struct Large(common::Peer);

#[dope_fiber::service]
impl Large {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        peer.warm(db, common::Kind::Read).await;
        let row = [
            b"D\0\x03\0\x0a\0\x01\0\x03\0\0".as_slice(),
            &[b'x'; 196_608],
        ]
        .concat();
        let over = [
            b"D\0\x04\0\x0a\0\x01\0\x04\0\0".as_slice(),
            &[b'y'; 262_144],
        ]
        .concat();
        let one = [wire::BOUND, &row, wire::DONE].concat();
        let two = [wire::BOUND, &over, wire::DONE].concat();
        let told = [&one, &two, wire::OK].concat();
        peer.step(&common::Item::reads(3), &told);
        let calls = [(); 3].map(|()| common::Item::read().run(db).into_owned());
        let mut answers = peer.answers(calls.join()).await;
        let first = answers.next().expect("three").expect("as long as `most`");
        assert!(first.len() == 1 && first[0].len() == 196_608);
        let second = answers.next().expect("three");
        assert_eq!(second, Err(pg::Error::Long));
        let third = answers.next().expect("three");
        assert_eq!(third.expect("behind it"), ["x"]);
    }
}

#[test]
fn large() {
    common::Play(1).run(Large(common::Peer::open(65536)));
}

struct Notice(common::Peer);

#[dope_fiber::service]
impl Notice {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        let first = [
            wire::BOUND,
            &common::Item::row(b'a'),
            &common::Item::row(b'b'),
            b"N\0\0\0\x05\0",
            &common::Item::row(b'c'),
        ]
        .concat();
        let rest = [
            b"S\0\0\0\x06\0\0",
            &common::Item::row(b'd')[..],
            b"A\0\0\0\x0a\0\0\0\0\0\0",
            &common::Item::row(b'e'),
            b"C\0\0\0\x0dSELECT 5\0",
            wire::IDLE,
        ]
        .concat();
        peer.step(&common::Item::reads(1), &first);
        peer.step(b"", &rest);
        let rows = peer.read(db).await;
        assert_eq!(rows.expect("five"), ["a", "b", "c", "d", "e"]);
    }
}

#[test]
fn notice() {
    common::Play(1).run(Notice(common::Peer::open(65536)));
}

struct Dies(common::Peer);

#[dope_fiber::service]
impl Dies {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        for cut in [0, 13] {
            peer.start();
            peer.step(&common::Item::reads(1), &wire::OK[..cut]);
            peer.eof = true;
            assert_eq!(peer.read(db).await, Err(pg::Error::Fault(LOST)));
        }
        peer.start();
        peer.step(wire::PUT, &[wire::BOUND, wire::GONE].concat());
        peer.eof = true;
        let unknown = pg::Error::Unknown {
            name: "Item.put",
            why: Some(LOST),
        };
        assert_eq!(peer.put(db).await, Err(unknown));
        peer.start();
        peer.step(wire::BEGIN, wire::OPEN);
        let tx = peer.answers(db.begin()).await.expect("begin");
        peer.eof = true;
        peer.drive().await;
        let end = common::Item::read().run(&tx).into_owned().await;
        assert_eq!(end, Err(pg::Error::Fault(LOST)));
    }
}

#[test]
fn dies() {
    common::Play(1).run(Dies(common::Peer::new(256)));
}

struct Torn(common::Peer);

impl Torn {
    #[dope_fiber::fiber]
    async fn half(
        peer: &mut common::Peer,
        db: pg::Database<common::Item>,
        (put, reply): (&[u8], &[u8]),
    ) {
        let text = "x".repeat(5 * defaults::QUESTION);
        let whole = common::Item::longs(&text);
        let (head, tail) = whole.split_at(defaults::QUESTION / 2);
        peer.step(&[put, head].concat(), reply);
        let long = common::Item::long(&text).run(db).into_owned();
        let end = peer.drive().select(long).await;
        assert!(matches!(end, several::Either::Left(())));
        let mut sent = peer.rest();
        let other = common::Item::read().run(db).into_owned();
        let end = time::sleep(timer::Span::ms(20)).select(other).await;
        assert!(matches!(end, several::Either::Left(_)));
        sent.extend(peer.rest());
        assert!(sent.len() < tail.len() && tail.starts_with(&sent));
    }

    #[dope_fiber::fiber]
    async fn renew(peer: &mut common::Peer, db: pg::Database<common::Item>) {
        let dials = peer.dials();
        peer.start();
        peer.step(&common::Item::reads(1), wire::OK);
        let other = peer.read(db).await;
        assert_eq!(other.expect("on another connection"), ["x"]);
        assert_eq!(peer.dials(), dials + 1);
    }
}

#[dope_fiber::service]
impl Torn {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        peer.warm(db, common::Kind::Put).await;
        let given = block! {
            Self::half(peer, db, (wire::PUT, wire::BOUND)).await;
            assert_eq!(peer.dials(), 1);
            peer.step(b"", &[wire::GONE, wire::IDLE].concat());
            peer.drive().await;
            for slot in [1, 2] {
                let mut next = common::Peer::on(peer.net.clone(), slot, 65536);
                Self::renew(&mut next, db).await;
                Self::half(&mut next, db, (b"", b"")).await;
            }
        };
        let put = common::Item::put().run(db).into_owned();
        let (put, ()) = (put, given).join().await;
        assert_eq!(put, Ok(1), "cut with his neighbour");
    }
}

#[test]
fn torn() {
    common::Play(1).run(Torn(common::Peer::open(65536)));
}

struct Stale(common::Peer);

#[dope_fiber::service]
impl Stale {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        peer.step(&common::Item::reads(1), &[STALE, wire::IDLE].concat());
        peer.start();
        peer.step(&common::Item::reads(1), wire::OK);
        assert_eq!(peer.read(db).await.expect("asked again"), ["x"]);
        peer.step(wire::PUT, &[STALE, wire::IDLE].concat());
        peer.start();
        peer.step(wire::PUT, wire::KEPT);
        assert_eq!(peer.put(db).await, Ok(1));
        assert_eq!(peer.dials(), 3);

        peer.step(wire::BEGIN, wire::OPEN);
        let tx = peer.answers(db.begin()).await.expect("begin");
        peer.step(&common::Item::reads(1), &[STALE, wire::FAILED].concat());
        let one = common::Item::read().run(&tx).into_owned();
        let one = peer.answers(one).await;
        assert!(matches!(one, Err(pg::Error::Database(report)) if report.code() == "0A000"));
        drop(tx);
        peer.step(wire::UNDO, wire::BACK);
        peer.start();
        peer.step(&common::Item::reads(1), wire::OK);
        assert_eq!(peer.read(db).await.expect("on a new connection"), ["x"]);
        assert_eq!(peer.dials(), 4);
    }
}

#[test]
fn stale() {
    common::Play(1).run(Stale(common::Peer::open(256)));
}

struct Reset(common::Peer);

#[dope_fiber::service]
impl Reset {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        for state in *b"ITEW" {
            peer.step(wire::BEGIN, wire::OPEN);
            let tx = peer.answers(db.begin()).await.expect("begin");
            if state == b'E' || state == b'I' {
                let failed = [wire::ERROR, wire::FAILED].concat();
                peer.step(&common::Item::reads(1), &failed);
                let one = common::Item::read().run(&tx).into_owned();
                let one = peer.answers(one).await;
                assert!(matches!(one, Err(pg::Error::Database(_))));
            }
            if state == b'I' {
                peer.step(b"Q\0\0\0\x0bCOMMIT\0", wire::BACK);
                let end = peer.answers(tx.commit()).await;
                assert_eq!(end, Err(pg::Error::Aborted));
            } else {
                if state == b'W' {
                    peer.step(&common::Item::reads(1), wire::BOUND);
                    let ask = common::Item::read().run(&tx).into_owned();
                    let end = peer.drive().select(ask).await;
                    assert!(matches!(end, several::Either::Left(())));
                    peer.step(b"", &[wire::ROW, wire::DONE, wire::TX].concat());
                }
                drop(tx);
                peer.step(wire::UNDO, wire::BACK);
            }
            peer.step(&common::Item::reads(1), wire::OK);
            assert_eq!(peer.read(db).await.expect("a clean connection"), ["x"]);
        }
        assert_eq!(peer.dials(), 1);
        peer.step(wire::BEGIN, wire::OPEN);
        drop(peer.answers(db.begin()).await.expect("begin"));
        peer.step(wire::UNDO, &[wire::ERROR, wire::FAILED].concat());
        peer.start();
        peer.step(&common::Item::reads(1), wire::OK);
        assert_eq!(peer.read(db).await.expect("another connection"), ["x"]);
        assert_eq!(peer.dials(), 2);
    }
}

#[test]
fn reset() {
    common::Play(1).run(Reset(common::Peer::open(1)));
}

struct Points(common::Peer);

#[dope_fiber::service]
impl Points {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        const POINT: &[u8] = b"Q\0\0\0\x11SAVEPOINT s1\0";
        const LEAVE: &[u8] = b"Q\0\0\0\x33ROLLBACK TO SAVEPOINT s1; RELEASE SAVEPOINT s1\0";
        const ABORTED: &[u8] = b"E\0\0\0\x0fC25P02\0Mx\0\0";
        let peer = &mut self.0;
        peer.step(wire::BEGIN, wire::OPEN);
        let mut tx = peer.answers(db.begin()).await.expect("begin");
        for fail in [false, true] {
            peer.step(POINT, b"C\0\0\0\x0eSAVEPOINT\0Z\0\0\0\x05T");
            drop(peer.answers(tx.savepoint()).await.expect("savepoint"));
            let data = if fail {
                [wire::ERROR, wire::FAILED, ABORTED, wire::FAILED].concat()
            } else {
                let left = b"C\0\0\0\x0dROLLBACK\0C\0\0\0\x0cRELEASE\0";
                [left, wire::TX, &common::Item::part(b'x'), wire::TX].concat()
            };
            peer.step(&[LEAVE, &common::Item::reads(1)].concat(), &data);
            let read = common::Item::read().run(&tx).into_owned();
            match peer.answers(read).await {
                Ok(rows) => assert!(!fail && rows == ["x"]),
                Err(pg::Error::Database(report)) => {
                    assert!(fail && report.code() == "25P02", "{report}");
                }
                Err(error) => panic!("{error}"),
            }
        }
    }
}

#[test]
fn points() {
    common::Play(1).run(Points(common::Peer::open(256)));
}

struct Mix(common::Peer);

#[dope_fiber::service]
impl Mix {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        for kind in [common::Kind::Read, common::Kind::Put, common::Kind::Long] {
            peer.warm(db, kind).await;
        }
        let ask = common::Item::reads(2);
        let two = [&common::Item::part(b'x'), wire::OK].concat();
        peer.step(
            &[&ask, wire::PUT, &ask].concat(),
            &[&two, wire::KEPT, &two].concat(),
        );
        let read = || common::Item::read().run(db).into_owned();
        let put = common::Item::put().run(db).into_owned();
        let [first, last] = [[(); 2], [(); 2]].map(|two| two.map(|()| read()).join());
        let all = (first, put, last).join();
        let (first, put, last) = peer.answers(all).await;
        assert_eq!(put, Ok(1));
        for answer in first.chain(last) {
            assert_eq!(answer.expect("read"), ["x"]);
        }
        for size in [1, 2, 5].map(|n| n * defaults::QUESTION + 7) {
            let text = "x".repeat(size);
            peer.step(&common::Item::reads(1), wire::OK);
            peer.step(&common::Item::longs(&text), wire::OK);
            peer.step(&common::Item::reads(1), wire::OK);
            let long = common::Item::long(&text).run(db).into_owned();
            let all = (read(), long, read()).join();
            let (a, long, b) = peer.answers(all).await;
            for answer in [a, long, b] {
                assert_eq!(answer.expect("answer"), ["x"], "{size}");
            }
        }
        let text = "x".repeat(defaults::QUESTION - 40);
        let long = || common::Item::long(&text).run(db).into_owned();
        peer.step(&common::Item::longs(&text), wire::OK);
        peer.step(&common::Item::longs(&text), wire::OK);
        let (a, b) = peer.answers((long(), long()).join()).await;
        for answer in [a, b] {
            assert_eq!(answer.expect("answer"), ["x"]);
        }
    }
}

#[test]
fn mix() {
    common::Play(1).run(Mix(common::Peer::open(65536)));
}

struct Every(common::Peer, usize);

#[dope_fiber::service]
impl Every {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let Self(peer, cut) = self;
        let cut = *cut;
        peer.warm(db, common::Kind::Read).await;
        peer.warm(db, common::Kind::Put).await;
        peer.chunk = if cut.is_multiple_of(2) { 1 } else { 7 };
        let one = common::Item::part(b'a');
        let two = [&one[..], &common::Item::part(b'b')].concat();
        let all = [&two, wire::IDLE, wire::KEPT].concat();
        peer.step(
            &[&common::Item::reads(2), wire::PUT].concat(),
            &all[..cut.min(all.len())],
        );
        peer.eof = true;
        let read = || common::Item::read().run(db).into_owned();
        let put = common::Item::put().run(db).into_owned();
        let (a, b, put) = peer.answers((read(), read(), put).join()).await;
        for (answer, text, end) in [(a, "a", one.len()), (b, "b", two.len())] {
            match answer {
                Ok(rows) => assert!(cut >= end && rows == [text], "{cut}"),
                Err(error) => {
                    assert!(cut < end, "{cut}");
                    assert_eq!(error, pg::Error::Fault(LOST), "{cut}");
                }
            }
        }
        match put {
            Ok(count) => assert!(cut >= all.len() && count == 1, "{cut}"),
            Err(error) => {
                assert!(cut < all.len(), "{cut}");
                let name = "Item.put";
                let why = Some(LOST);
                assert_eq!(error, pg::Error::Unknown { name, why }, "{cut}");
            }
        }
    }
}

#[test]
fn every() {
    for cut in 0..=102 {
        common::Play(1).run(Every(common::Peer::open(65536), cut));
    }
}

struct Broken(common::Peer);

#[dope_fiber::service]
impl Broken {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        for data in [
            wire::IDLE,
            b"X\0\0\0\x04",
            b"D\0\0\0\x03",
            b"D\x80\0\0\0",
            b"C\0\0\0\x06XX",
            b"2\0\0\0\x04C\0\0\0\x0dDELETE 1\0D\0\0\0\x06\0\0",
            b"2\0\0\0\x04C\0\0\0\x0dDELETE 1\x002\0\0\0\x04",
            b"E\0\0\0\x05\0E\0\0\0\x05\0",
            b"2\0\0\0\x04C\0\0\0\x0dDELETE 1\0Z\0\0\0\x05X",
            b"2\0\0\0\x04C\0\0\0\x0dDELETE 1\0Z\0\0\0\x04",
            b"2\0\0\0\x04C\0\0\0\x0dDELETE 1\0Z\0\0\0\x06IX",
        ] {
            peer.start();
            peer.step(wire::PUT, data);
            let answer = peer.put(db).await;
            let Err(pg::Error::Unknown { why, .. }) = answer else {
                panic!("{answer:?} of {data:?}")
            };
            assert!(matches!(why, Some(pg::Fault::Broken(_))), "{why:?}");
        }
    }
}

#[test]
fn broken() {
    common::Play(1).run(Broken(common::Peer::new(65536)));
}
