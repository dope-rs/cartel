pub mod common;

use dope_test::alloc;

#[global_allocator]
static ALLOC: alloc::Tracker = alloc::Tracker;

#[derive(pg::Table)]
#[table("series")]
pub struct Series {
    pub n: i32,
    pub bad: i32,
    pub ratio: i32,
    pub huge: String,
}

#[pg::queries(most = 16 << 10)]
impl Series {
    fn list() -> Stream<i32> {
        Self::select(|s| s.n)
    }

    fn bad() -> Stream<i32> {
        Self::select(|s| s.bad).filter(|s| s.n <= 3)
    }

    fn ratio() -> Stream<i32> {
        Self::select(|s| s.ratio)
    }

    fn huge() -> Stream<String> {
        Self::select(|s| s.huge).filter(|s| s.n == 1)
    }

    fn add() -> u64 {
        "INSERT INTO marks VALUES (1)"
    }

    fn size(data: &[u8]) -> i32 {
        "SELECT octet_length($1)"
    }
}

struct Scan;

#[dope_fiber::service]
impl Scan {
    async fn serve(&mut self, db: pg::Database<Series>) -> Result<(), pg::Error> {
        use dope_test::alloc::Span;
        use pg::value::Cause;
        let mut rows = Series::bad().run(db);
        assert_eq!(rows.next().await?, Some(1));
        assert_eq!(
            rows.next().await,
            Err(pg::Error::Value {
                column: 1,
                cause: Cause::Null
            })
        );
        assert_eq!(rows.next().await?, Some(3));
        assert_eq!(rows.next().await?, None);

        let mut tx = db.begin().await?;
        let mut rows = Series::list().run(&mut tx);
        for n in 1..=10 {
            assert_eq!(rows.next().await?, Some(n));
        }
        drop(rows);
        assert_eq!(Series::add().run(&tx).await?, 1);
        let mut point = tx.savepoint().await?;
        assert_eq!(Series::list().run(&mut point).next().await?, Some(1));
        point.release().await?;
        tx.rollback().await?;
        assert_eq!(Series::add().run(db).await?, 1);

        let mut rows = Series::ratio().run(db);
        for n in 1..500 {
            assert_eq!(rows.next().await?, Some(1 / (n - 500)));
        }
        assert!(
            matches!(rows.next().await, Err(pg::Error::Database(report)) if report.code() == "22012")
        );
        assert_eq!(rows.next().await?, None);
        assert_eq!(Series::huge().run(db).next().await, Err(pg::Error::Long));

        for n in [65_000, 65_536, 131_072, 1_000_000, 0, 5_000_000] {
            let data = vec![7; n];
            assert_eq!(Series::size(&data).run(db).await?, n as i32);
        }

        let mut slow = Series::list().run(db);
        assert_eq!(slow.next().await?, Some(1));
        assert_eq!(Series::size(&[1]).run(db).await?, 1);
        assert_eq!(slow.next().await?, Some(2));
        drop(slow);

        let mut rows = Series::list().run(db);
        assert_eq!(rows.next().await?, Some(1));
        let span = Span::begin();
        let mut n = 1;
        while let Some(row) = rows.next().await? {
            n += 1;
            assert_eq!(row, n);
        }
        span.zero();
        assert_eq!(n, 200_000);
        Ok(())
    }
}

#[test]
fn scan() -> Result<(), common::Error> {
    use crate::common::Cluster;
    let server = Cluster::start(
        "CREATE TABLE marks(id int);
         CREATE VIEW series AS SELECT n, nullif(n,2) bad, 1/(n-500) ratio,
           repeat('x',16384) huge FROM generate_series(1,200000) n",
    )?;
    server.config().run(Scan).expect("worker")?;
    Ok(())
}
