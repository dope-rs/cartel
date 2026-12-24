pub mod common;

use dope_test::alloc;

#[global_allocator]
static ALLOC: alloc::Tracker = alloc::Tracker;

#[derive(pg::Table, Debug, PartialEq)]
#[table("todos")]
pub struct Todo {
    pub id: i32,
    pub text: String,
}

#[pg::queries]
impl Todo {
    fn insert(row: &Todo) -> u64 {
        Self::insert(row)
    }

    fn all() -> Vec<Todo> {
        Self::select().order_by(|t| t.id)
    }

    fn rows() -> Rows<Todo> {
        Self::select().order_by(|t| t.id)
    }

    fn one(id: i32) -> Row<Todo> {
        "SELECT id, text FROM todos WHERE id = $1"
    }

    fn text(id: i32) -> Option<String> {
        Self::select(|t| t.text).filter(|t| t.id == id)
    }

    fn remove(id: i32) {
        Self::delete().filter(|t| t.id == id)
    }

    fn group() -> i64 {
        "SELECT txid_current()"
    }

    fn fail() -> Vec<i32> {
        "SELECT 10 / (2 - n) FROM generate_series(1, 2) n"
    }

    fn slow() -> i32 {
        "SELECT 1 FROM pg_sleep(0.05)"
    }
}

struct Life(common::Cluster);

#[dope_fiber::service]
impl Life {
    async fn serve(&mut self, db: pg::Database<Todo>) -> Result<(), pg::Error> {
        use dope::timer;
        use dope_fiber::ask::Full;
        use pg::value::Refused;
        let bad = Todo {
            id: 2,
            text: "x\0".into(),
        };
        assert_eq!(
            Todo::insert(&bad).run(db).await,
            Err(pg::Error::Send(Refused::Nul(1)))
        );
        let second = Todo {
            id: 2,
            text: "b".into(),
        };
        assert_eq!(Todo::insert(&second).run(db).await?, 1);
        let owned = Todo::all().run(db).await?;
        assert_eq!(owned.len(), 2);
        let span = alloc::Span::begin();
        let row = Todo::one(2).run(db).await?;
        assert_eq!(row.0.text, "b");
        let rows = Todo::rows().run(db).await?;
        assert_eq!(rows.len(), 2);
        for _ in 0..2 {
            for (item, expected) in rows.zip(&owned) {
                let item = item?;
                assert_eq!((item.id, item.text), (expected.id, expected.text.as_str()));
            }
        }
        span.zero();
        assert_eq!(Todo::one(2).run(db).into_owned().await?, second);
        assert_eq!(Todo::text(1).run(db).await?.as_deref(), Some("a"));
        assert_eq!(Todo::text(3).run(db).await?, None);
        assert_eq!(Todo::remove(3).run(db).await, Err(pg::Error::Missing));
        let mut shared = false;
        for _ in 0..100 {
            let pair = (Todo::group().run(db), Todo::group().run(db));
            let (a, b) = pair.try_join().await?;
            shared |= a == b;
        }
        assert!(shared, "two quick questions never share a transaction");
        let Err(pg::Error::Database(report)) = Todo::fail().run(db).await else {
            panic!("no report after the first row")
        };
        assert_eq!(report.code(), "22012");
        assert_eq!(report.message(), "division by zero");
        let many = [(); 9].map(|_| Todo::group().run(db));
        assert!(matches!(
            many.try_join().await,
            Err(pg::Error::Full(Full(8)))
        ));
        let slow = Todo::slow().run(db).timeout(timer::Span::ms(5));
        assert!(matches!(slow.await, Err(pg::Error::Late(_))));
        assert_eq!(Todo::text(2).run(db).await?.as_deref(), Some("b"));
        self.0.stop().expect("stop PostgreSQL");
        let gone = Todo::group().run(db).await;
        assert!(gone.is_err_and(|error| error.is_unavailable()));
        self.0.run().expect("run PostgreSQL again");
        assert_eq!(
            Todo::text(1)
                .run(db)
                .timeout(timer::Span::ms(5000))
                .await?
                .as_deref(),
            Some("a")
        );
        Ok(())
    }
}

#[test]
fn life() -> Result<(), common::Error> {
    let server = common::Cluster::start(
        "CREATE TABLE todos(id int PRIMARY KEY, text text NOT NULL);
         INSERT INTO todos VALUES (1, 'a')",
    )?;
    server.config().run(Life(server)).expect("worker")?;
    Ok(())
}
