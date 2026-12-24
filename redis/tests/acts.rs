pub mod common;

use std::io;

struct Acts<'a>(&'a dope_test::Relay);

#[dope_fiber::fiber]
async fn names(db: redis::Database, kind: &str) -> Result<Vec<String>, redis::Error> {
    let words = ["LIST", "FILTERBY", "ACLCAT", kind];
    let mut all: Vec<String> = db.raw("COMMAND", words).await?;
    all.retain(|name| !name.contains('|'));
    Ok(all)
}

#[dope_fiber::service]
impl Acts<'_> {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        use dope_fiber::several::Join;
        use std::time::Duration;
        let mut limit = Duration::from_millis(10);
        let (reads, writes) = (names(db, "read").await?, names(db, "write").await?);
        assert!(reads.len() > 70 && writes.len() > 100);
        for (mut all, keeps, last) in [(reads, false, "get"), (writes, true, "set")] {
            all.resize(all.len().next_multiple_of(16), last.into());
            for some in all.as_chunks::<16>().0 {
                let ends = loop {
                    self.0.open();
                    while db.ping().await.is_err_and(|error| error.is_unavailable()) {}
                    self.0.hold(0);
                    let asked = some.each_ref();
                    let asked = asked.map(|name| db.raw::<()>(name, ()).timeout(limit));
                    let ends = asked.join().await;
                    if self.0.came() != 0 {
                        break ends;
                    }
                    limit *= 2;
                };
                for (name, end) in some.iter().zip(ends) {
                    match end {
                        Err(redis::Error::Held) => assert!(name.starts_with('b'), "{name}"),
                        Err(redis::Error::Late) => assert!(!keeps, "{name} writes"),
                        Err(redis::Error::Unknown { name: told, .. }) => {
                            assert!(keeps, "{name} only reads");
                            assert_eq!(told, name.to_ascii_uppercase());
                        }
                        end => panic!("{name}: {end:?}"),
                    }
                }
            }
        }
        let (read, write, kill) = loop {
            self.0.open();
            let held = loop {
                match db.connection().await {
                    Ok(held) => break held,
                    Err(error) => assert!(error.is_unavailable(), "{error}"),
                }
            };
            self.0.hold(0);
            let words = ["KILL", "ID", "1"];
            let ends = (
                held.config_get::<Vec<String>>(&["port"]).timeout(limit),
                held.config_set(&[("port", "1")]).timeout(limit),
                held.raw::<u64>("CLIENT", words).timeout(limit),
            )
                .join()
                .await;
            if self.0.came() != 0 {
                break ends;
            }
            limit *= 2;
        };
        assert_eq!(read, Err(redis::Error::Late));
        let text = "CONFIG SET: the command may have run, no answer in the time given";
        assert!(matches!(write, Err(error) if error.to_string() == text));
        assert!(matches!(kill, Err(redis::Error::Unknown { name, .. }) if name == "CLIENT KILL"));
        Ok(())
    }
}

#[test]
fn acts() -> io::Result<()> {
    use crate::common::Server;
    use std::num::NonZeroU32;
    let server = Server::start(&[])?;
    let relay = dope_test::Relay::start(server.port)?;
    let mut config = Server::config(relay.port);
    config.max_connections = Some(NonZeroU32::MIN);
    let end = config.run(Acts(&relay));
    assert_eq!(end.expect("worker"), Ok(()));
    Ok(())
}
