//! channels by their names, as PostgreSQL has them

use dope::timer;

pub mod common;

const SOON: timer::Span = timer::Span::ms(10_000);

#[derive(pg::Table)]
#[table("pg_stat_activity")]
pub struct Work {
    pub pid: i32,
}

#[pg::queries]
impl Work {
    fn tell(channel: &str, payload: &str) {
        "SELECT pg_notify($1, $2)"
    }

    /// what the one listener has asked last
    fn asked() -> Option<String> {
        "SELECT query FROM pg_stat_activity WHERE query LIKE '%LISTEN%' AND pid <> pg_backend_pid()"
    }
}

struct News;

#[dope_fiber::service]
impl News {
    async fn serve(&mut self, both: (pg::Listen, pg::Database<Work>)) -> Result<(), pg::Error> {
        const NAME: &str = "Neue \"Aufträge\"";
        let (listen, db) = both;
        let mut news = listen.listen(NAME).await?;
        // as long as PostgreSQL lets it be
        let long = "ü".repeat(3_999);
        for payload in ["", &long] {
            Work::tell(NAME, payload).run(db).await?;
            let note = news.next().timeout(SOON).await?;
            assert_eq!((note.channel, note.payload), (NAME, payload));
        }
        let most = "x".repeat(63);
        news.listen(&most).await?;
        news.unlisten(NAME).await?;
        for channel in [NAME, &most] {
            Work::tell(channel, "last").run(db).await?;
        }
        assert_eq!(news.next().timeout(SOON).await?.channel, most);
        let asked = Work::asked().run(db).await?;
        assert_eq!(asked.as_deref(), Some("UNLISTEN \"Neue \"\"Aufträge\"\"\""));
        for (name, why) in [
            ("", "0 bytes"),
            ("a\0b", "NUL"),
            (&"x".repeat(64), "64 bytes"),
        ] {
            let Err(error) = news.listen(name).await else {
                panic!("{name:?} is a channel")
            };
            assert!(error.to_string().contains(why), "{error}");
        }
        Ok(())
    }
}

#[test]
fn news() -> Result<(), common::Error> {
    use crate::common::Cluster;
    use dope::native::Engine;
    use dope_fiber::Service as _;
    use dope_test::Told;
    let config = Cluster::start("")?;
    let config = (&config, config.config());
    News.run::<Engine, Told, 8>((&config.1, &config.1))
        .expect("a worker")?;
    Ok(())
}
