//! what only a real server can show: what stays in a connection, texts of all sizes, and the sums of scripts

pub mod common;

const GROW: redis::Script =
    redis::Script::new("redis.call('INCR', KEYS[1]) return string.rep('x', 17000000)");

struct Server;

impl Server {
    /// one watches, and another one changes what he watches, or does not
    #[dope_fiber::fiber]
    async fn watches(&self, db: redis::Database) -> Result<(), redis::Error> {
        db.set("n", 42).await?;
        let id = db.client_id().await?;
        for (key, end) in [("watched", None), ("n", Some((42,)))] {
            use redis::command::get;
            let held = db.connection().await?;
            held.watch(&[key]).await?;
            db.incr("watched").await?;
            assert_eq!(held.multi((get::<i64>("n"),)).await?, end, "{key}");
        }
        use redis::command::del;
        let held = db.connection().await?;
        held.watch(&["n"]).await?;
        let none: &[&str] = &[];
        let end = held.multi((del(none),)).await;
        assert!(matches!(end, Err(redis::Error::Database(e)) if e.code() == "ERR"));
        drop(held);
        assert_eq!(db.client_id().await?, id, "EXECABORT forgets the keys");
        let held = db.connection().await?;
        held.select(2).await?;
        assert_eq!(held.get::<Option<i64>>("n").await?, None);
        drop(held);
        assert_eq!(db.get::<i64>("n").await?, 42);
        assert_ne!(db.client_id().await?, id, "it stands in another database");
        Ok(())
    }

    #[dope_fiber::fiber]
    async fn sizes(&self, db: redis::Database) -> Result<(), redis::Error> {
        use dope_fiber::several::Join;
        let id = db.client_id().await?;
        for size in [65_500, 65_536, 200_000, 16 << 20] {
            let value = vec![b'y'; size];
            let calls = (db.incr("m"), db.set("big", &value), db.strlen("big"));
            let (one, two, len) = calls.join().await;
            assert_eq!((one.is_ok(), two, len), (true, Ok(()), Ok(size as u64)));
        }
        let back: Vec<u8> = db.most(17 << 20).get("big").await?;
        assert!(back.len() == 16 << 20 && back.iter().all(|&byte| byte == b'y'));
        let small = db.connection().await?.most(4);
        assert_eq!(small.ping().await, Err(redis::Error::Long));
        assert_eq!(small.most(1024).client_id().await?, id);
        Ok(())
    }

    #[dope_fiber::fiber]
    async fn scripts(&self, db: redis::Database) -> Result<(), redis::Error> {
        use dope_manifold::desk::Miss;
        use redis::Fault;
        for count in 0..130 {
            let text = format!("return {count}{}", " ".repeat(count)).leak();
            db.raw::<()>("SCRIPT", ["LOAD", text]).await?;
            let script = redis::Script::new(text);
            assert_eq!(db.eval::<u64>(&script, (), ()).await?, count as u64);
        }
        let told: String = db.raw("INFO", ["commandstats"]).await?;
        let is_known = told.contains("cmdstat_evalsha:calls=130,");
        assert!(is_known && !told.contains("cmdstat_eval:"), "{told}");
        // of a script whose answer is too long it is told that it may have run
        let long = db.eval::<String>(&GROW, ["grown"], ()).await;
        let why = Some(Fault::Miss(Miss::Long));
        let name = String::from("EVAL");
        assert_eq!(long.err(), Some(redis::Error::Unknown { name, why }));
        assert_eq!(db.get::<i64>("grown").await?, 1);
        Ok(())
    }
}

#[dope_fiber::service]
impl Server {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        assert_eq!(db.client_getname::<String>().await?, "first");
        self.scripts(db).await?;
        self.watches(db).await?;
        self.sizes(db).await
    }
}

#[test]
fn server() {
    use redis::command::client_getname;
    use std::num::NonZeroU32;
    let server = common::Server::start(&[]).expect("Redis");
    let mut config = common::Server::config(server.port);
    config.address.as_mut().expect("an address").database = Some(1);
    config.name = Some("first".into());
    let own = client_getname::<String>();
    config.after_connect(own, "first").expect("a command");
    config.max_connections = NonZeroU32::new(2);
    config.run(Server).expect("answers");
}
