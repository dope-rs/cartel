//! who waits for the connection of his worker, or for the lock of another one

use crate::common::shop;
use dope::timer;
use std::{array, pin, task};

pub mod common;

struct Line;

#[dope_fiber::service]
impl Line {
    async fn serve(&mut self, db: sqlite::Database<shop::All>) -> Result<(), sqlite::Error> {
        use dope_fiber::{Op, several::Join};
        let ms = |ms| std::time::Duration::from_millis(ms);
        let tx = db.begin().await?;
        let hold = block! {
            dope_fiber::time::sleep(ms(20)).await;
            tx.commit().await?;
            shop::Item::next().run(db).await
        };
        let mut flow = shop::Number::flow(1).run(db);
        let ends = (
            hold,
            db.begin().immediate().timeout(ms(1)),
            shop::Item::next().run(db),
            flow.next().timeout(ms(2)),
            shop::Item::next().run(db),
        );
        let (last, begin, first, next, second) = ends.join().await;
        assert!(matches!(begin.err(), Some(sqlite::Error::Elapsed(_))));
        assert!(matches!(next.err(), Some(sqlite::Error::Elapsed(_))));
        assert_eq!((first?, second?, last?), (4, 5, 6));
        assert_eq!(flow.next().await?, Some(1));
        Ok(())
    }
}

/// one after the other, and who has gone holds up nobody
#[test]
fn line() -> Result<(), sqlite::Error> {
    let (_dir, config) = common::file("line");
    config.run(Line).expect("a worker")
}

/// looks no sooner than after these pauses
struct Again {
    begin: sqlite::Begin<shop::All, sqlite::Exclusive>,
    pauses: array::IntoIter<u64, 7>,
    last: Option<(timer::Tick, u64)>,
}

impl dope_fiber::Op for Again {
    type Output = Result<sqlite::Transaction<shop::All>, sqlite::Error>;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let now = turn.now();
        if let Some((last, ms)) = self.last.take() {
            use dope::timer::Span;
            assert!(now.since(last) >= Span::ms(ms), "{ms}");
        }
        let end = pin::Pin::new(&mut self.begin).poll(turn);
        if end.is_pending() {
            self.last = self.pauses.next().map(|ms| (now, ms));
        } else {
            assert_eq!(self.pauses.len(), 0);
        }
        end
    }
}

const BUSY: std::time::Duration = std::time::Duration::from_millis(200);

struct Locks;

#[dope_fiber::service]
impl Locks {
    async fn serve(
        &mut self,
        a: sqlite::Database<shop::All>,
        b: sqlite::Database<shop::All>,
    ) -> Result<(), sqlite::Error> {
        use dope::Away;
        use dope_fiber::{Op, several::Join};
        use std::{error::Error as _, time::Instant};
        let tx = a.begin().immediate().await?;
        let start = Instant::now();
        let begin = Again {
            begin: b.begin().exclusive(),
            pauses: [1, 2, 4, 8, 16, 32, 50].into_iter(),
            last: None,
        };
        let Err(end) = begin.await else {
            panic!("two have one lock");
        };
        assert!(matches!(end, sqlite::Error::Busy) && start.elapsed() >= BUSY);
        assert!(end.source().is_some_and(|why| why.is::<Away>()));
        assert!(sqlite::Error::Held.source().is_none());
        // a statement waits for the lock as well, and so does the first one of a transaction
        assert!(shop::Item::put(4).run(b).now_or_never().await.is_none());
        assert_eq!(shop::Item::count().run(b).await?, 3);
        let idle = b.begin().await?;
        let end = block! {
            dope_fiber::time::sleep(std::time::Duration::from_millis(5)).await;
            tx.commit().await
        };
        let (end, put) = (end, shop::Item::put(4).run(&idle)).join().await;
        end?;
        put?;
        idle.commit().await?;
        // but not one that has read: what it knows would be old
        let reader = b.begin().await?;
        assert_eq!(shop::Item::count().run(&reader).await?, 4);
        let tx = a.begin().immediate().await?;
        shop::Item::put(5).run(&tx).await?;
        let end = shop::Item::put(6).run(&reader).await;
        assert!(matches!(end, Err(sqlite::Error::Busy)), "{end:?}");
        // the end of a writer waits for all who read, and is undone if they stay
        let (end, ()) = (tx.commit(), block! { drop(reader) }).join().await;
        end?;
        let reader = b.begin().await?;
        assert_eq!(shop::Item::count().run(&reader).await?, 5);
        let tx = a.begin().immediate().await?;
        shop::Item::put(6).run(&tx).await?;
        let end = tx.commit().await;
        assert!(matches!(end, Err(sqlite::Error::Busy)), "{end:?}");
        drop(reader);
        assert_eq!(shop::Item::count().run(a).await?, 5);
        Ok(())
    }
}

#[test]
fn locks() -> Result<(), sqlite::Error> {
    use dope::native::Engine;
    use dope_fiber::Service as _;
    use dope_manifold::log::Stderr;
    let (_dir, mut config) = common::file("locks");
    config.limits.busy_timeout = BUSY;
    let end = Locks.run::<Engine, Stderr, 0>((&config, &config));
    end.expect("a worker")
}

struct Late;

#[dope_fiber::service]
impl Late {
    async fn serve(&mut self, db: sqlite::Database<shop::All>) -> Result<(), sqlite::Error> {
        use dope_fiber::several::Join;
        use std::thread::sleep;
        let tx = db.begin().await?;
        sleep(BUSY);
        let both = (
            shop::Number::sum(100_000).run(&tx),
            shop::Item::count().run(&tx),
        );
        let (sum, count) = both.join().await;
        assert_eq!((sum?, count?), (5_000_050_000, 3));
        Ok(())
    }
}

/// a wait counts from its own beginning, not from that of the turn
#[test]
fn late() -> Result<(), sqlite::Error> {
    let (_dir, mut config) = common::file("late");
    config.limits.hold = std::time::Duration::from_secs(10);
    config.limits.busy_timeout = BUSY;
    config.run(Late).expect("a worker")
}

/// polls once
struct Once<'a, T>(&'a mut T);

impl<T: dope_fiber::Op + Unpin> dope_fiber::Op for Once<'_, T> {
    type Output = bool;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let end = pin::Pin::new(&mut *self.0).poll(turn);
        task::Poll::Ready(end.is_ready())
    }
}

/// what is forgotten with the connection in it
#[derive(Clone, Copy)]
enum Gone {
    Transaction,
    Stream,
    Answer,
    Within,
}

#[dope_fiber::service]
impl Gone {
    async fn serve(&mut self, db: sqlite::Database<shop::All>) -> Result<(), sqlite::Error> {
        use dope_fiber::Op;
        use std::mem::forget;
        // without an end of its own the wait would be for ever
        let limit = std::time::Duration::from_secs(5);
        match self {
            Self::Transaction => forget(db.begin().await?),
            Self::Stream => {
                let mut flow = shop::Number::flow(2).run(db);
                assert_eq!(flow.next().await?, Some(1));
                forget(flow);
            }
            Self::Answer => {
                let mut slow = shop::Item::flood().run(db);
                assert!(!Once(&mut slow).await);
                forget(slow);
            }
            Self::Within => {
                let tx = db.begin().await?;
                let mut slow = shop::Item::flood().run(&tx);
                assert!(!Once(&mut slow).await);
                forget(slow);
                let end = shop::Item::count().run(&tx).timeout(limit).await;
                assert!(matches!(end, Err(sqlite::Error::Busy)), "{end:?}");
            }
        }
        for _ in 0..2 {
            let end = shop::Item::count().run(db).timeout(limit).await;
            assert!(matches!(end, Err(sqlite::Error::Busy)), "{end:?}");
            let end = db.begin().timeout(limit).await;
            assert!(matches!(end.err(), Some(sqlite::Error::Busy)));
        }
        Ok(())
    }
}

/// a connection that never comes back is waited for no longer than a lock
#[test]
fn gone() -> Result<(), sqlite::Error> {
    for what in [Gone::Transaction, Gone::Stream, Gone::Answer, Gone::Within] {
        let (_dir, mut config) = common::file("gone");
        config.limits.busy_timeout = std::time::Duration::from_millis(20);
        config.limits.hold = std::time::Duration::from_secs(10);
        config.run(what).expect("a worker")?;
    }
    Ok(())
}
