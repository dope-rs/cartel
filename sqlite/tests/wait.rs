//! who waits for the connection of his worker, or for the lock of another one

use crate::common::shop;
use dope::timer;
use dope_fiber::Service as _;
use dope_manifold::log;
use dope_test::play;
use std::{pin, task};

pub mod common;

/// how long one waits for a lock, or for the connection of his own worker
const BUSY: std::time::Duration = std::time::Duration::from_millis(200);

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
    let _net = play::Net::new();
    Line.run::<play::Engine, log::Stderr, 0>(&config)
        .expect("a worker")
}

/// when each look at a lock was, in milliseconds after the one before
struct Looks<T>(T, Option<timer::Tick>, Vec<u64>);

impl<T> Looks<T> {
    const fn of(op: T) -> Self {
        Self(op, None, Vec::new())
    }
}

impl<T: dope_fiber::Op + Unpin> dope_fiber::Op for Looks<T> {
    type Output = (T::Output, Vec<u64>);

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use std::mem::take;
        let now = turn.now();
        if let Some(last) = self.1.replace(now) {
            self.2.push(now.since(last).get());
        }
        let end = pin::Pin::new(&mut self.0).poll(turn);
        end.map(|end| (end, take(&mut self.2)))
    }
}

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
        use std::error::Error as _;
        let tx = a.begin().immediate().await?;
        let (end, looks) = Looks::of(b.begin().exclusive()).await;
        // the last pause ends with the wait, and no alarm of dope rings before its millisecond is over
        let pauses = [1, 2, 4, 8, 16, 32, 50, 50, 29].map(|ms| ms + 1);
        assert_eq!(looks, pauses);
        let Err(end) = end else {
            panic!("two have one lock");
        };
        assert!(matches!(end, sqlite::Error::Busy));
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
    let (_dir, mut config) = common::file("locks");
    config.limits.busy_timeout = BUSY;
    let _net = play::Net::new();
    let end = Locks.run::<play::Engine, log::Stderr, 0>((&config, &config));
    end.expect("a worker")
}

/// is over in the turn after this one
struct Next(bool);

impl dope_fiber::Op for Next {
    type Output = ();

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use dope::timer::Due;
        use std::mem::replace;
        if replace(&mut self.0, true) {
            return task::Poll::Ready(());
        }
        turn.by(Due::PAST);
        task::Poll::Pending
    }
}

struct Late;

#[dope_fiber::service]
impl Late {
    async fn serve(
        &mut self,
        a: sqlite::Database<shop::All>,
        b: sqlite::Database<shop::All>,
    ) -> Result<(), sqlite::Error> {
        use dope_fiber::several::Join;
        use std::thread::sleep;
        let tx = a.begin().immediate().await?;
        let end = block! {
            Next(false).await;
            tx.commit().await
        };
        sleep(BUSY);
        // both look once more in the next turn, before the lock goes
        let ends = (shop::Item::put(9).run(b), shop::Item::count().run(a), end);
        let (put, count, end) = ends.join().await;
        put?;
        assert!((3..=4).contains(&count?));
        end
    }
}

/// a wait counts from its own beginning, however long the turn has lasted before it
#[test]
fn late() -> Result<(), sqlite::Error> {
    use dope::native::Engine;
    let (_dir, mut config) = common::file("late");
    config.limits.busy_timeout = BUSY;
    let end = Late.run::<Engine, log::Stderr, 0>((&config, &config));
    end.expect("a worker")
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
        use std::mem::forget;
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
                let (end, looks) = Looks::of(shop::Item::count().run(&tx)).await;
                assert!(matches!(end, Err(sqlite::Error::Busy)), "{end:?}");
                assert!((200..=201).contains(&looks.iter().sum::<u64>()));
            }
        }
        for _ in 0..2 {
            let (end, looks) = Looks::of(shop::Item::count().run(db)).await;
            assert!(matches!(end, Err(sqlite::Error::Busy)), "{end:?}");
            assert!((200..=201).contains(&looks.iter().sum::<u64>()));
            let (end, looks) = Looks::of(db.begin()).await;
            assert!(matches!(end.err(), Some(sqlite::Error::Busy)));
            assert!((200..=201).contains(&looks.iter().sum::<u64>()));
        }
        Ok(())
    }
}

/// a connection that never comes back is waited for no longer than a lock
#[test]
fn gone() -> Result<(), sqlite::Error> {
    for what in [Gone::Transaction, Gone::Stream, Gone::Answer, Gone::Within] {
        let (_dir, mut config) = common::file("gone");
        config.limits.busy_timeout = BUSY;
        config.limits.hold = std::time::Duration::from_secs(10);
        let _net = play::Net::new();
        what.run::<play::Engine, log::Stderr, 0>(&config)
            .expect("a worker")?;
    }
    Ok(())
}
