use dope_test::alloc;
use std::{pin, task};

pub mod common;

#[global_allocator]
static ALLOC: alloc::Tracker = alloc::Tracker;

#[derive(sqlite::Table)]
#[table("tasks")]
pub struct Chore {
    id: i64,
    name: String,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE tasks(id INTEGER NOT NULL,name TEXT NOT NULL)",
    "INSERT INTO tasks VALUES(1,'first')"
])])]
impl Chore {
    fn list(name: &str) -> Rows<Self> {
        "WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM r WHERE i<1000) SELECT i,$1 FROM r"
    }

    fn mixed() -> Rows<u8> {
        "SELECT 256 UNION ALL SELECT 7"
    }

    fn fail() -> Rows<i64> {
        "SELECT abs(-9223372036854775808)"
    }

    fn one() -> i64 {
        "SELECT 1"
    }

    fn empty() -> Rows<Self> {
        "SELECT 1,'text' WHERE 0"
    }

    fn slow() -> Rows<Self> {
        "WITH RECURSIVE o(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM o WHERE n<1000)
         SELECT (WITH RECURSIVE r(i) AS (VALUES(n) UNION ALL SELECT i+1 FROM r WHERE i<n+5000)
            SELECT max(i) FROM r),'slow' FROM o"
    }
}

struct Together<'a, F>(Option<sqlite::Database<Chore>>, pin::Pin<&'a mut F>);

impl<F: dope_fiber::Op<Output = Result<i64, sqlite::Error>>> dope_fiber::Await for Together<'_, F> {
    type Output<'l> = F::Output;

    fn look<'l>(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> task::Poll<Self::Output<'l>> {
        if let Some(db) = self.0.take() {
            let mut op = pin::pin!(Chore::list("first").run(db));
            let task::Poll::Ready(result) = op.as_mut().look(turn, loan) else {
                panic!("idle engine")
            };
            let mut rows = result?;
            assert!(self.1.as_mut().poll(turn).is_pending());
            assert_eq!(rows.next().expect("first")?.name, "first");
            return task::Poll::Pending;
        }
        self.1.as_mut().poll(turn)
    }
}

struct Walk;

impl dope_fiber::Service for Walk {
    type Input = sqlite::Database<Chore>;
    type Output = Result<(), sqlite::Error>;

    async fn serve(&mut self, db: Self::Input, frame: &mut dope_fiber::Frame) -> Self::Output {
        use dope_fiber::{Await, block};
        use o3::data::bytes::write::Records;
        let other = block! { Chore::one().run(db).await };
        assert_eq!(Together(Some(db), pin::pin!(other)).wait(frame).await?, 1);
        let tx = db.begin().wait(frame).await?;
        {
            use dope_test::alloc::Span;
            let span = Span::begin();
            let mut rows = Chore::list("text").run(&tx).wait(frame).await?;
            assert_eq!(rows.next().expect("first")?.id, 1);
            let mut walk = rows.walk();
            for id in 2..=1000 {
                let row = <sqlite::Rows<Chore> as Records>::next(&mut walk).expect("row")?;
                assert_eq!((row.id, row.name), (id, "text"));
            }
            assert!(<sqlite::Rows<Chore> as Records>::next(&mut walk).is_none());
            span.zero();
            assert!(rows.next().is_none());
            assert!(matches!(
                <sqlite::Rows<Chore> as Records>::next(&mut rows.walk()),
                Some(Err(sqlite::Error::Closed))
            ));
        }
        {
            let rows = Chore::empty().run(&tx).wait(frame).await?;
            let mut walk = rows.walk();
            assert!(<sqlite::Rows<Chore> as Records>::next(&mut walk).is_none());
            drop(walk);
            assert_eq!(Chore::one().run(&tx).wait(frame).await?, 1);
        }
        {
            let rows = Chore::slow().run(&tx).wait(frame).await?;
            let mut walk = rows.walk();
            let mut count = 0;
            let end = loop {
                match <sqlite::Rows<Chore> as Records>::next(&mut walk) {
                    Some(Ok(_)) => count += 1,
                    end => break end.transpose().map(|_row| ()),
                }
            };
            assert!(matches!(end, Err(sqlite::Error::Held)), "{end:?}");
            assert!((2..1000).contains(&count), "{count}");
        }
        {
            let mut rows = Chore::mixed().run(&tx).wait(frame).await?;
            assert!(matches!(rows.next(), Some(Err(sqlite::Error::Value(_)))));
            assert_eq!(rows.next().transpose()?, Some(7));
            assert!(rows.next().is_none());
        }
        tx.commit().wait(frame).await?;
        assert!(matches!(
            Chore::fail().run(db).wait(frame).await,
            Err(sqlite::Error::Database(_))
        ));
        Ok(())
    }
}

#[test]
fn walk() -> Result<(), sqlite::Error> {
    use crate::common::file;
    let (_dir, config) = file("walk");
    config.run(Walk).expect("worker")
}
