use crate::common::post::{self, ask};
use dope::timer;
use std::cell;

/// how a question ended in a word, and what that says of its number
type Said = (&'static str, dope_test::Fate);

/// asks a played server, and holds what is told against what the server has kept
pub struct Asker<'a> {
    pub world: &'a post::World,
    fates: cell::RefCell<Vec<(u64, dope_test::Fate)>>,
    /// two numbers of one transaction, kept both or neither
    twins: cell::RefCell<Vec<(u64, u64)>>,
}

impl<'a> From<&'a post::World> for Asker<'a> {
    fn from(world: &'a post::World) -> Self {
        Self {
            world,
            fates: cell::RefCell::default(),
            twins: cell::RefCell::default(),
        }
    }
}

impl Asker<'_> {
    /// what was told of a number has to be right now, and at the end
    fn fate(&self, id: u64, fate: dope_test::Fate) {
        self.fates.borrow_mut().push((id, fate));
        self.holds(id, fate);
    }

    fn holds(&self, id: u64, fate: dope_test::Fate) {
        let count = self.world.kept(id);
        let is_right = match fate {
            dope_test::Fate::There => count == 1,
            dope_test::Fate::Gone => count == 0,
            dope_test::Fate::Either => count < 2,
        };
        assert!(is_right, "{id} is kept {count} times, and told as {fate:?}");
    }

    pub fn end(&self) {
        for (id, fate) in self.fates.take() {
            self.holds(id, fate);
        }
        for (one, two) in self.twins.take() {
            let (one, two) = (self.world.kept(one), self.world.kept(two));
            assert_eq!(one, two, "half of a transaction is kept");
        }
    }

    /// what one question outside of a transaction came to
    fn judge(
        &self,
        what: ask::What,
        id: u64,
        end: Result<Vec<String>, pg::Error>,
    ) -> Result<Said, pg::Error> {
        let rows = post::World::rows(id);
        let size = rows.iter().map(|text| 11 + text.len()).sum::<usize>();
        let is_write = what.name().is_some();
        let most = if is_write {
            use pg::defaults::WRITTEN;
            WRITTEN as usize
        } else {
            post::World::MOST
        };
        let is_long = size > most;
        Ok(match end {
            Ok(found) if what == ask::What::Put => {
                assert_eq!(found, [rows.len().to_string()]);
                ("done", dope_test::Fate::There)
            }
            Ok(found) => {
                assert!(found == rows, "{what:?} {id}: {found:?}");
                assert!(!is_long, "{id} is longer than it may be");
                (
                    "done",
                    if is_write {
                        dope_test::Fate::There
                    } else {
                        dope_test::Fate::Gone
                    },
                )
            }
            Err(pg::Error::Missing) => {
                assert!(what == ask::What::One && rows.is_empty());
                ("missing", dope_test::Fate::Gone)
            }
            Err(pg::Error::Many) => {
                assert!((is_write || what == ask::What::One) && rows.len() > 1);
                ("many", dope_test::Fate::Gone)
            }
            Err(pg::Error::Long) => {
                assert!(is_long, "{what:?} {id}");
                ("long", dope_test::Fate::Gone)
            }
            Err(pg::Error::Database(report)) => {
                assert_eq!(report.message(), id.to_string(), "{what:?}: {report}");
                ("refused", dope_test::Fate::Gone)
            }
            Err(pg::Error::Stmt { report, .. }) => {
                assert_eq!(report.message(), "unknown");
                ("unread", dope_test::Fate::Gone)
            }
            Err(pg::Error::Unknown { name, why }) => {
                assert_eq!(Some(name), what.name());
                if why.is_none() {
                    self.world.leaves(id);
                }
                ("unknown", dope_test::Fate::Either)
            }
            Err(pg::Error::Late(_)) => {
                self.world.leaves(id);
                ("late", dope_test::Fate::Gone)
            }
            Err(pg::Error::Fault(_)) => ("away", dope_test::Fate::Gone),
            Err(error) => return Err(error),
        })
    }

    /// reads some of its rows or all, and slowly
    #[dope_fiber::fiber]
    async fn flow(
        &self,
        db: pg::Database<ask::Ask>,
        id: u64,
        limit: timer::Span,
    ) -> Result<&'static str, pg::Error> {
        let want = post::World::rows(id);
        let mut rows = ask::Ask::flow(id.cast_signed()).run(db);
        let stop = [usize::MAX, 1, 0][(id % 3) as usize];
        let mut got = 0;
        let said = loop {
            if got == stop {
                break "stopped";
            }
            if self.world.is_hit(8) {
                use dope_fiber::time::sleep;
                sleep(timer::Span::ms(20)).await;
            }
            match rows.next().timeout(limit).await {
                Ok(Some(text)) => {
                    assert!(text == want[got], "{id}: {text}");
                    got += 1;
                }
                Ok(None) => {
                    assert_eq!(got, want.len(), "{id}");
                    break "done";
                }
                Err(pg::Error::Long) => {
                    assert!(want[got].len() + 11 > post::World::MOST);
                    break "long";
                }
                Err(pg::Error::Database(report)) => {
                    assert_eq!(report.message(), id.to_string(), "{report}");
                    break "refused";
                }
                Err(pg::Error::Stmt { .. }) => break "unread",
                Err(pg::Error::Late(_)) => break "late",
                Err(pg::Error::Fault(_)) => break "away",
                Err(error) => return Err(error),
            }
        };
        self.world.leaves(id);
        Ok(said)
    }

    /// what a question in a transaction came to, none if the transaction has failed with it
    fn step(
        &self,
        id: u64,
        end: Result<(), pg::Error>,
    ) -> Result<Option<dope_test::Fate>, pg::Error> {
        Ok(match end {
            Ok(()) => Some(dope_test::Fate::There),
            Err(pg::Error::Late(_)) => {
                self.world.leaves(id);
                Some(dope_test::Fate::Either)
            }
            // nobody has asked, or it was read and too long
            Err(pg::Error::Stmt { .. } | pg::Error::Long) => Some(dope_test::Fate::Gone),
            Err(pg::Error::Database(report)) => {
                let own = [&*id.to_string(), "struck", "stale"];
                assert!(own.contains(&report.message()), "{id}: {report}");
                None
            }
            Err(pg::Error::Fault(_)) => None,
            Err(error) => return Err(error),
        })
    }

    /// reads a number, all of it or the first of a stream
    #[dope_fiber::fiber]
    async fn within(
        tx: &mut pg::Transaction<ask::Ask>,
        id: u64,
        limit: timer::Span,
    ) -> Result<(), pg::Error> {
        let want = post::World::rows(id);
        if id.is_multiple_of(8) {
            let read = ask::Ask::read(id.cast_signed()).run(&*tx).into_owned();
            let rows = read.timeout(limit).await?;
            assert!(rows == want, "{id}: {rows:?}");
        } else {
            let mut rows = ask::Ask::flow(id.cast_signed()).run(tx);
            let row = rows.next().timeout(limit).await?;
            assert!(row == want.first().map(|row| &**row), "{id}: {row:?}");
        }
        Ok(())
    }

    #[dope_fiber::fiber]
    async fn put(
        &self,
        ask: impl dope_fiber::Op<Output = Result<u64, pg::Error>>,
        id: u64,
        limit: timer::Span,
    ) -> Result<Option<dope_test::Fate>, pg::Error> {
        let end = ask.timeout(limit).await.map(|count| {
            assert_eq!(count, post::World::rows(id).len() as u64);
        });
        self.step(id, end)
    }

    /// the second write, behind a savepoint that is kept, dropped or undone
    #[dope_fiber::fiber]
    async fn point(
        &self,
        tx: &mut pg::Transaction<ask::Ask>,
        id: u64,
        limit: timer::Span,
    ) -> Result<dope_test::Fate, pg::Error> {
        let Ok(mut point) = tx.savepoint().timeout(limit).await else {
            return Ok(dope_test::Fate::Gone);
        };
        let put = ask::Ask::put(id.cast_signed()).run(&point).into_owned();
        let fate = self.put(put, id, limit).await?;
        if id % 8 == 1 {
            // one in it that nobody ends
            let _ = point.savepoint().timeout(limit).await;
        }
        Ok(match id % 8 {
            3 => dope_test::Fate::Gone,
            5 => match point.rollback().timeout(limit).await {
                Ok(()) => dope_test::Fate::Gone,
                Err(_) => dope_test::Fate::Either,
            },
            _ => match point.release().timeout(limit).await {
                Ok(()) => fate.expect("a savepoint that has failed is released"),
                Err(_) => dope_test::Fate::Either,
            },
        })
    }

    #[dope_fiber::fiber]
    async fn both(
        &self,
        db: pg::Database<ask::Ask>,
        one: u64,
        limit: timer::Span,
    ) -> Result<&'static str, pg::Error> {
        let two = one + 8;
        let mut tx = match db.begin().timeout(limit).await {
            Ok(tx) => tx,
            Err(pg::Error::Late(_) | pg::Error::Fault(_)) => return Ok("away"),
            Err(error) => return Err(error),
        };
        let put = ask::Ask::put(one.cast_signed()).run(&tx).into_owned();
        let mut first = self.put(put, one, limit).await?;
        let mut second = dope_test::Fate::Gone;
        if one % 2 == 1 {
            second = self.point(&mut tx, two, limit).await?;
        } else {
            let end = Self::within(&mut tx, one, limit).await;
            first = self.step(one, end)?.and(first);
        }
        let mut fates = [dope_test::Fate::Gone; 2];
        let said = match one % 8 {
            4 | 7 => {
                drop(tx);
                "dropped"
            }
            2 => {
                let _ = tx.rollback().timeout(limit).await;
                "undone"
            }
            _ => match tx.commit().timeout(limit).await {
                Ok(()) => {
                    let first = first.expect("a transaction that has failed is kept");
                    fates = [first, second];
                    "kept"
                }
                Err(pg::Error::Unknown { name, .. }) => {
                    assert_eq!(name, "COMMIT");
                    if (first, second) == (Some(dope_test::Fate::There), dope_test::Fate::There) {
                        self.twins.borrow_mut().push((one, two));
                    }
                    fates = [dope_test::Fate::Either; 2];
                    "unknown"
                }
                Err(pg::Error::Aborted) => "aborted",
                Err(pg::Error::Database(report)) if report.code() == "23505" => "refused",
                Err(pg::Error::Late(_) | pg::Error::Fault(_)) => "away",
                Err(error) => return Err(error),
            },
        };
        self.fate(one, fates[0]);
        self.fate(two, fates[1]);
        Ok(said)
    }

    /// what a question came to in a word, or as an error that nobody may be told here
    #[dope_fiber::fiber]
    pub async fn ask(
        &self,
        db: pg::Database<ask::Ask>,
        what: ask::What,
        id: u64,
        limit: timer::Span,
    ) -> Result<&'static str, pg::Error> {
        let key = id.cast_signed();
        let end = match what {
            ask::What::Flow => return self.flow(db, id, limit).await,
            ask::What::Both => return self.both(db, id, limit).await,
            ask::What::Read => {
                let read = ask::Ask::read(key).run(db).into_owned();
                read.timeout(limit).await
            }
            ask::What::One => {
                let one = ask::Ask::one(key).run(db).into_owned();
                one.timeout(limit).await.map(|text| vec![text])
            }
            ask::What::Long => {
                use pg::defaults::QUESTION;
                let size = [1, QUESTION - 80, 3 * QUESTION][(id % 3) as usize];
                let text = "x".repeat(size);
                let long = ask::Ask::long(key, &text).run(db).into_owned();
                long.timeout(limit).await
            }
            ask::What::Put => {
                let put = ask::Ask::put(key).run(db).into_owned();
                put.timeout(limit)
                    .await
                    .map(|count| vec![count.to_string()])
            }
            ask::What::Look => {
                let look = ask::Ask::look(key).run(db).into_owned();
                look.timeout(limit)
                    .await
                    .map(|row| row.into_iter().collect())
            }
            ask::What::Sure => {
                let sure = ask::Ask::sure(key).run(db).into_owned();
                sure.timeout(limit)
                    .await
                    .map(|row| row.into_iter().collect())
            }
        };
        let (said, fate) = self.judge(what, id, end)?;
        self.fate(id, fate);
        Ok(said)
    }
}
