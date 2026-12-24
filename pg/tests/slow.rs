pub mod common;

#[derive(pg::Table)]
#[table("naps")]
pub struct Nap {
    pub id: i32,
}

#[pg::queries]
impl Nap {
    fn long() -> i32 {
        "SELECT 1 FROM pg_sleep(1)"
    }

    fn quick(id: i32) -> i32 {
        "SELECT $1"
    }

    fn list() -> Vec<i32> {
        Self::select(|n| n.id)
    }

    fn put(id: i32) -> u64 {
        Self::insert(|n| n.id = id)
    }

    fn is_there(id: i32) -> bool {
        "SELECT EXISTS (SELECT FROM naps WHERE id = $1)"
    }

    fn guests() -> i64 {
        "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'"
    }
}

struct Start;

#[dope_fiber::service]
impl Start {
    async fn serve(&mut self, db: pg::Database<Nap>) -> Result<(), pg::Error> {
        let all = (
            Nap::quick(1).run(db).into_owned(),
            Nap::list().run(db).into_owned(),
            Nap::put(2).run(db).into_owned(),
            Nap::is_there(3).run(db).into_owned(),
        );
        all.try_join().await?;
        dope_fiber::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(Nap::guests().run(db).await?, 1, "more than one connection");
        Ok(())
    }
}

struct Beside;

#[dope_fiber::service]
impl Beside {
    async fn serve(&mut self, db: pg::Database<Nap>) -> Result<(), pg::Error> {
        const MOST: std::time::Duration = std::time::Duration::from_millis(300);
        for _ in 0..2 {
            let quick = block! {
                let mut most = std::time::Duration::ZERO;
                for id in 0..100 {
                    use std::time;
                    let start = time::Instant::now();
                    let two = [id, -id].map(|id| Nap::quick(id).run(db).into_owned());
                    for (got, id) in two.join().await.zip([id, -id]) {
                        assert_eq!(got?, id);
                    }
                    most = most.max(start.elapsed());
                    dope_fiber::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                Ok::<_, pg::Error>(most)
            };
            let long = [(); 3].map(|()| Nap::long().run(db).into_owned());
            let (long, most) = (long.join(), quick).join().await;
            for one in long {
                assert_eq!(one?, 1);
            }
            let most = most?;
            assert!(most < MOST, "a quick one waited {most:?}");
        }
        Ok(())
    }
}

#[test]
fn beside() -> Result<(), common::Error> {
    use crate::common::Cluster;
    let server = Cluster::start("CREATE TABLE naps(id int)")?;
    let config = server.config();
    config.run(Start).expect("worker")?;
    config.run(Beside).expect("worker")?;
    Ok(())
}
