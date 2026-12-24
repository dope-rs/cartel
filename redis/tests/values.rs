pub mod common;

#[derive(redis::Shape)]
#[shape(lines)]
struct Stats {
    redis_version: String,
    absent: Option<u64>,
}

#[derive(redis::Shape)]
#[shape(map)]
struct Hash {
    a: i64,
}

struct Values;

#[dope_fiber::service]
impl Values {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        use redis::{
            Command,
            command::{decr, del, get, incr},
        };
        use std::time::Duration;
        assert_eq!(db.client_getname::<String>().await?, "first");
        assert_eq!(db.get::<Option<i64>>("n").await?, None);
        assert!(matches!(
            db.get::<i64>("n").await,
            Err(redis::Error::Form { .. })
        ));
        db.set("n", 42).await?;
        assert!(!db.set_nx("n", 7).await?);
        assert_eq!(db.get::<i64>("n").await?, 42);
        let pair: [Option<i64>; 2] = db.mget(&["n", "none"]).await?;
        assert_eq!(pair, [Some(42), None]);
        db.rpush("list", &["a", "b"]).await?;
        assert_eq!(db.lrange::<Vec<String>>("list", 0, -1).await?, ["a", "b"]);
        assert!(matches!(db.get::<i64>("list").await,
            Err(redis::Error::Database(e)) if e.code() == "WRONGTYPE"));

        assert_eq!(db.multi((get::<i64>("n"), incr("n"))).await?, (42, 43));
        let (err, n) = db.multi((get::<i64>("list").checked(), decr("n"))).await?;
        assert!(matches!(err, Err(e) if e.code() == "WRONGTYPE"));
        assert_eq!(n, 42);
        let calls = [
            Command::raw::<i64>("INCR", ["n"]),
            Command::raw::<i64>("DECR", ["n"]),
        ];
        assert_eq!(db.multi(&calls[..]).await?, [43, 42]);
        assert!(matches!(db.multi((del(&[] as &[&str]),)).await,
            Err(redis::Error::Database(e)) if e.code() == "ERR"));

        let stats: Stats = db.info(Some(b"server")).await?;
        let line = format!("redis_version:{}\r\n", stats.redis_version);
        assert!(db.info::<String>(Some(b"server")).await?.contains(&line));
        assert_eq!(stats.absent, None);
        db.hset("hash", &[("b", 2), ("a", 1)]).await?;
        let hash: Hash = db.hgetall("hash").await?;
        assert_eq!(hash.a, 1);

        let ttl = Duration::from_secs(60);
        assert_eq!(db.hset("h", &[("f", "one")]).await?, 1);
        assert_eq!(db.hpexpire_xx("h", ttl, &["f"]).await?, [0]);
        let words = ["h", "60000", "FIELDS", "1", "f"];
        assert_eq!(db.raw::<[i64; 1]>("HPEXPIRE", words).await?, [1]);
        assert_eq!(db.hpexpire_xx("h", ttl * 2, &["f"]).await?, [1]);
        let words = ["h", "FIELDS", "1", "f"];
        let [left] = db.raw::<[i64; 1]>("HPTTL", words).await?;
        assert!(left > 60_000 && left <= 120_000);
        assert_eq!(db.hdel("h", &["f"]).await?, 1);
        assert_eq!(db.hpexpire_xx("h", ttl, &["f"]).await?, [-2]);
        assert_eq!(db.hdel("h", &["f"]).await?, 0);
        db.zadd("z", &[(1.0, "a"), (2.0, "b")]).await?;
        let last: Vec<(String, f64)> = db.zrevrange_withscores("z", 0, 0).await?;
        assert_eq!(last, [("b".into(), 2.0)]);

        let none: &[&str] = &[];
        assert!(db.pfadd("sketch", none).await?);
        assert_eq!(db.exists(&["sketch"]).await?, 1);
        db.rpush("line", &["a"]).await?;
        for end in [db.rpush("line", none).await, db.lpush("line", none).await] {
            assert!(matches!(&end, Err(redis::Error::Database(_))), "{end:?}");
        }
        let fields: &[(&str, &str)] = &[];
        let end = db.xadd("stream", "*", fields).await;
        assert!(matches!(&end, Err(redis::Error::Database(_))), "{end:?}");
        let words = ["COUNT", "1", "STREAMS", "BLOCK", "0"];
        assert_eq!(db.raw::<Option<()>>("XREAD", words).await?, None);
        Ok(())
    }
}

#[test]
fn values() {
    use redis::command::client_getname;
    let server = common::Server::start(&[]).expect("Redis");
    let mut db = common::Server::config(server.port);
    db.address.as_mut().expect("address").database = Some(1);
    db.name = Some("first".into());
    let own = client_getname::<String>();
    db.after_connect(own, "first").expect("the name is given");
    db.run(Values).expect("worker").expect("commands");
}

struct Sizes;

#[dope_fiber::service]
impl Sizes {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        use redis::Script;
        const LARGE: Script = Script::new("return {string.rep('x',16777199)}");
        let id = db.client_id().await?;
        for _ in 0..2 {
            let wide = db.most(16 << 20);
            let [text] = wide.eval::<[Vec<u8>; 1]>(&LARGE, (), ()).await?;
            assert!(text.len() == 16_777_199 && text.iter().all(|&byte| byte == b'x'));
        }
        for size in [65_500, 65_536, 200_000, 300 << 20, 16 << 20] {
            let value = vec![b'y'; size];
            let calls = (db.incr("m"), db.set("big", &value), db.strlen("big"));
            let (one, two, len) = calls.join().await;
            assert_eq!((one.is_ok(), two, len), (true, Ok(()), Ok(size as u64)));
        }
        let back: Vec<u8> = db.most(17 << 20).get("big").await?;
        assert!(back.len() == 16 << 20 && back.iter().all(|&byte| byte == b'y'));
        let conn = db.connection().await?.most(4);
        assert_eq!(conn.ping().await, Err(redis::Error::Long));
        assert_eq!(conn.most(1024).client_id().await?, id);
        assert_eq!(db.client_id().await?, id, "no answer was too long for it");
        Ok(())
    }
}

#[test]
fn sizes() {
    let server = common::Server::start(&[]).expect("Redis");
    let db = common::Server::config(server.port);
    db.run(Sizes).expect("worker").expect("commands");
}
