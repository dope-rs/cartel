pub mod common;

use crate::common::wire;
use dope::timer;
use dope_fiber::time;

struct Under(common::Peer);

#[dope_fiber::service]
impl Under {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let ask = || common::Item::read().run(db).into_owned();
        self.0.warm(db, common::Kind::Read).await;
        let mut is_under = false;
        for _ in 0..100 {
            use crate::common::wire::{DONE, ROW};
            let peer = &mut self.0;
            let one = common::Item::reads(1);
            peer.step(&one, &[wire::BOUND, ROW].concat());
            let second = block! {
                time::sleep(timer::Span::ms(1)).await;
                ask().await
            };
            let server = block! {
                peer.drive().await;
                time::sleep(timer::Span::ms(3)).await;
                let end = [DONE, wire::IDLE].concat();
                let is_under = peer.is_sending();
                if is_under {
                    peer.step(&one, &[&end, wire::OK].concat());
                } else {
                    peer.step(b"", &end);
                    peer.step(&one, wire::OK);
                }
                peer.drive().await;
                is_under
            };
            let (one, two, seen) = (ask(), second, server).join().await;
            for answer in [one, two] {
                assert_eq!(answer.expect("answer"), ["x"]);
            }
            is_under |= seen;
            if is_under {
                break;
            }
        }
        assert!(is_under, "the second waits for the end of the first");
    }
}

#[test]
fn under() {
    common::Play(1).run(Under(common::Peer::open(65536)));
}

struct Half(common::Peer);

#[dope_fiber::service]
impl Half {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use pg::defaults::FLIGHT;
        const MANY: usize = FLIGHT / 2 + 1;
        let peer = &mut self.0;
        let ask = || common::Item::read().run(db).into_owned();
        peer.warm(db, common::Kind::Read).await;
        peer.step(&common::Item::reads(MANY), wire::BOUND);
        let late = block! {
            peer.drive().await;
            time::sleep(timer::Span::ms(30)).await;
            let all = common::Item::part(b'x').repeat(MANY);
            peer.step(b"", &[&all[wire::BOUND.len()..], wire::IDLE].concat());
            let two = common::Item::part(b'x').repeat(2);
            peer.step(&common::Item::reads(2), &[&two, wire::IDLE].concat());
            peer.drive().await;
        };
        let next = block! {
            time::sleep(timer::Span::ms(10)).await;
            ask().await
        };
        let last = block! {
            time::sleep(timer::Span::ms(20)).await;
            ask().await
        };
        let first = [(); MANY].map(|()| ask()).join();
        let (first, next, last, ()) = (first, next, last, late).join().await;
        for answer in first.chain([next, last]) {
            assert_eq!(answer.expect("answer"), ["x"]);
        }
    }
}

#[test]
fn half() {
    common::Play(1).run(Half(common::Peer::open(65536)));
}

struct Early(common::Peer);

#[dope_fiber::service]
impl Early {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use crate::common::wire::ERROR;
        use pg::Error;
        use std::cell::Cell;
        let peer = &mut self.0;
        peer.warm(db, common::Kind::Read).await;
        let is_told = &Cell::new(false);
        peer.step(&common::Item::reads(3), &common::Item::part(b'x'));
        let ask = || common::Item::read().run(db).into_owned();
        let first = block! {
            let answer = ask().await;
            is_told.set(true);
            answer
        };
        let server = block! {
            peer.drive().await;
            time::sleep(timer::Span::ms(200)).await;
            assert!(is_told.get(), "the first waits for the others");
            peer.step(b"", &[wire::BOUND, ERROR, wire::IDLE].concat());
            peer.step(&common::Item::reads(1), wire::OK);
            peer.drive().await;
        };
        let (first, refused, last, ()) = (first, ask(), ask(), server).join().await;
        for answer in [first, last] {
            assert_eq!(answer.expect("answer"), ["x"]);
        }
        assert!(matches!(refused, Err(Error::Database(report)) if report.code() == "22012"));
    }
}

#[test]
fn early() {
    common::Play(1).run(Early(common::Peer::open(65536)));
}

struct Late(common::Peer);

#[dope_fiber::service]
impl Late {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use pg::defaults::SLOW;
        let peer = &mut self.0;
        peer.warm(db, common::Kind::Read).await;
        let ask = || common::Item::read().run(db).into_owned();
        peer.step(&common::Item::reads(1), b"");
        let fast = block! {
            time::sleep(timer::Span::ms(SLOW.get() + 50)).await;
            ask().await
        };
        let server = block! {
            peer.drive().await;
            let mut other = common::Peer::on(peer.net.clone(), 2, 65536);
            other.start();
            other.step(&common::Item::reads(1), wire::OK);
            other.drive().await;
            time::sleep(timer::Span::ms(30)).await;
            peer.step(b"", wire::OK);
            peer.drive().await;
        };
        let (slow, fast, ()) = (ask(), fast, server).join().await;
        for answer in [slow, fast] {
            assert_eq!(answer.expect("answer"), ["x"]);
        }
    }
}

#[test]
fn late() {
    common::Play(2).run(Late(common::Peer::open(65536)));
}
