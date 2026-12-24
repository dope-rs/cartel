pub mod common;

use crate::common::wire;
use dope::timer;
use dope_fiber::{several, time};

struct Leave(common::Peer);

#[dope_fiber::service]
impl Leave {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        let left = common::Item::one().run(db).into_owned().now_or_never();
        assert!(left.await.is_none(), "answered before it was sent");
        for cut in [0, 13] {
            peer.step(&common::Item::reads(1), &wire::OK[..cut]);
            let ask = common::Item::read().run(db).into_owned();
            let end = peer.drive().select(ask).await;
            assert!(matches!(end, several::Either::Left(())));
            peer.step(b"", &wire::OK[cut..]);
            peer.step(&common::Item::reads(1), wire::OK);
            let next = peer.read(db).await;
            assert_eq!(next.expect("behind who has left"), ["x"]);
        }
    }
}

#[test]
fn leave() {
    common::Play(1).run(Leave(common::Peer::open(256)));
}

struct Whose(common::Peer);

#[dope_fiber::service]
impl Whose {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use pg::defaults::PATIENCE;
        let peer = &mut self.0;
        peer.warm(db, common::Kind::Read).await;
        peer.step(&common::Item::reads(2), b"");
        let left = block! {
            let ask = common::Item::read().run(db).into_owned();
            let end = peer.drive().select(ask).await;
            assert!(matches!(end, several::Either::Left(())));
            time::sleep(timer::Span::ms(PATIENCE.get() + 500)).await;
            let part = common::Item::part(b'x');
            peer.step(b"", &[&part, wire::OK].concat());
            peer.drive().await;
            peer.dials()
        };
        let ask = common::Item::read().run(db).into_owned();
        let (answer, dials) = (ask, left).join().await;
        assert_eq!(answer.expect("who still waits"), ["x"]);
        assert_eq!(dials, 1);
    }
}

#[test]
fn whose() {
    common::Play(1).run(Whose(common::Peer::open(256)));
}

struct Gone(common::Peer);

#[dope_fiber::service]
impl Gone {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        let peer = &mut self.0;
        peer.warm(db, common::Kind::Read).await;
        let ask = || common::Item::read().run(db).into_owned();
        peer.step(&common::Item::reads(2), b"");
        let gone = block! {
            let end = ask().timeout(timer::Span::ms(100)).await;
            assert!(matches!(end, Err(pg::Error::Late(_))));
        };
        let server = block! {
            peer.drive().await;
            let mut aside = common::Peer::on(peer.net.clone(), 2, 256);
            aside.step(wire::CANCEL, b"");
            aside.drive().await;
            peer.step(b"", &[wire::CANCELED, wire::IDLE].concat());
            peer.drive().await;
            aside.eof = true;
            aside.drive().await;
            peer.step(&common::Item::reads(1), wire::OK);
            peer.drive().await;
        };
        let ((), second, ()) = (gone, ask(), server).join().await;
        assert_eq!(second.expect("asked again"), ["x"]);
    }
}

#[test]
fn gone() {
    common::Play(1).run(Gone(common::Peer::open(65536)));
}

#[derive(Clone, Copy, PartialEq)]
enum How {
    Met,
    Refused,
    Stuck,
    Keyless,
}

struct Stray(common::Peer, How);

#[dope_fiber::service]
impl Stray {
    async fn serve(&mut self, db: pg::Database<common::Item>) {
        use crate::common::wire::{KEPT, PUT};
        const NAME: &str = "Item.put";
        let Self(peer, how) = self;
        let how = *how;
        peer.warm(db, common::Kind::Put).await;
        peer.step(&PUT.repeat(2), b"");
        let left = block! {
            let ask = common::Item::put().run(db).into_owned();
            let end = ask.timeout(timer::Span::ms(100)).await;
            assert_eq!(end, Err(pg::Error::Unknown { name: NAME, why: None }));
        };
        let server = block! {
            peer.drive().await;
            if how == How::Keyless {
                return;
            }
            if how == How::Refused {
                use dope_test::play;
                let aside = peer.net.at(2);
                while !aside.is_flying(play::What::Connect) {
                    time::sleep(timer::Span::ms(1)).await;
                }
                return aside.fail(play::What::Connect, 1);
            }
            let mut aside = common::Peer::on(peer.net.clone(), 2, 256);
            aside.step(wire::CANCEL, b"");
            aside.drive().await;
            if how == How::Stuck {
                aside.eof = true;
                return aside.drive().await;
            }
            peer.step(b"", &[KEPT, wire::CANCELED, wire::IDLE].concat());
            peer.drive().await;
            time::sleep(timer::Span::ms(20)).await;
            assert!(!peer.is_sending(), "asked while the cancel is out");
            aside.eof = true;
            aside.drive().await;
            peer.step(PUT, KEPT);
            peer.drive().await;
        };
        let other = common::Item::put().run(db).into_owned();
        let ((), other, ()) = (left, other, server).join().await;
        if how == How::Met {
            assert_eq!(other, Ok(1), "not asked again when the cancel met it");
        } else {
            use dope_manifold::desk::Miss;
            use pg::Fault;
            let why = Some(Fault::Miss(Miss::Lost));
            assert_eq!(other, Err(pg::Error::Unknown { name: NAME, why }));
        }
    }
}

#[test]
fn cancel() {
    common::Play(1).run(Stray(common::Peer::open(256), How::Met));
}

#[test]
fn deaf() {
    common::Play(1).run(Stray(common::Peer::open(256), How::Refused));
}

#[test]
fn stuck() {
    common::Play(1).run(Stray(common::Peer::open(256), How::Stuck));
}

#[test]
fn keyless() {
    use crate::common::wire::HELLO;
    let mut peer = common::Peer::new(256);
    peer.step(HELLO, b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I");
    peer.prepare();
    common::Play(1).run(Stray(peer, How::Keyless));
}
