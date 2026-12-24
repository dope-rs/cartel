pub mod common;

use redis::words;

struct Script(common::Peer);

#[dope_fiber::service]
impl Script {
    async fn serve(&mut self, db: redis::Database) {
        use dope::timer::Span;
        use redis::command::eval;
        const SCRIPT: redis::Script = redis::Script::new("return 73");
        const _: redis::Script = redis::Script::new("return 'BUSYGROUP', NOT_LOADING");
        let hash = b"*5\r\n$7\r\nEVALSHA\r\n$40\r\n3b19115a27387a78e01ca1732cbcadfc43fc7b93\r\n$1\r\n1\r\n$1\r\nk\r\n$1\r\n4\r\n";
        let text = b"*5\r\n$4\r\nEVAL\r\n$9\r\nreturn 73\r\n$1\r\n1\r\n$1\r\nk\r\n$1\r\n4\r\n";
        let peer = &self.0;
        for error in [
            b"-NOPERM denied\r\n".as_slice(),
            b"-NOSCRIPTS other\r\n",
            b"*1\r\n-NOSCRIPT nested\r\n",
        ] {
            let (out, ()) = (
                db.eval::<Vec<i64>>(&SCRIPT, words::One("k"), words::One(4))
                    .timeout(Span::ms(500)),
                peer.reply(hash, error, 1),
            )
                .join()
                .await;
            assert!(matches!(out, Err(redis::Error::Database(_))));
        }
        let retry = async move {
            peer.reply(hash, b"-NOSCRIPT missing\r\n", 1).await;
            peer.reply(text, b"-NOSCRIPT again\r\n", 1).await;
        };
        let (out, ()) = (
            db.eval::<i64>(&SCRIPT, words::One("k"), words::One(4))
                .timeout(Span::ms(500)),
            retry,
        )
            .join()
            .await;
        assert!(matches!(out, Err(redis::Error::Database(e)) if e.message() == "NOSCRIPT again"));
        let batch = common::Play::batch(&[text]);
        let (out, ()) = (
            db.multi((eval::<i64>(&SCRIPT, words::One("k"), words::One(4)),)),
            peer.reply(&batch, b"+OK\r\n+QUEUED\r\n*1\r\n:73\r\n", 1),
        )
            .join()
            .await;
        assert_eq!(out, Ok((73,)));
    }
}

#[test]
fn script() {
    common::Play::run(Script(common::Peer::default()));
}

#[derive(redis::Shape)]
#[shape(flat)]
struct Entry(String, u64);

#[derive(redis::Shape, Debug, PartialEq)]
struct Pair(String, u64);

#[derive(redis::Shape, Debug, PartialEq)]
enum Reply {
    #[shape(integer)]
    Done(i64),
    #[shape(tag = "x")]
    Data(Pair),
}

struct Answers;

#[dope_fiber::service]
impl Answers {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        use dope_manifold::desk::Miss;
        use redis::Fault;
        use std::time::Duration;
        const ROWS: redis::Script = redis::Script::new("return {'a',1,'b',2}");
        const DATA: redis::Script = redis::Script::new("return {'x',{'a',2}}");
        const FAIL: redis::Script =
            redis::Script::new("return redis.error_reply('ERR script failed')");
        const INSERT: redis::Script = redis::Script::new(
            "if redis.call('HSETNX',KEYS[1],ARGV[1],ARGV[2])==0 then return 0 end \
             local r=redis.pcall('HPEXPIRE',KEYS[1],ARGV[3],'FIELDS',1,ARGV[1]) \
             if r.err then redis.call('HDEL',KEYS[1],ARGV[1]) return r end return r[1]",
        );
        const GROW: redis::Script =
            redis::Script::new("redis.call('INCR', KEYS[1]) return string.rep('x', 17000000)");
        let rows = db.eval::<Vec<Entry>>(&ROWS, (), ()).await?;
        assert_eq!((rows[1].0.as_str(), rows[1].1), ("b", 2));
        let data = Reply::Data(Pair("a".into(), 2));
        assert_eq!(db.eval::<Reply>(&DATA, (), ()).await?, data);
        let text = "return 73";
        let sum = db.script_load(text).await?;
        assert_eq!(sum, "3b19115a27387a78e01ca1732cbcadfc43fc7b93");
        let done = db.eval::<Reply>(&redis::Script::new(text), (), ()).await?;
        assert_eq!(done, Reply::Done(73));
        for _ in 0..2 {
            use redis::Report;
            let failed = db.eval::<Result<i64, Report>>(&FAIL, (), ()).await?;
            assert!(matches!(failed, Err(e) if e.message() == "ERR script failed"));
        }
        let ttl = Duration::from_secs(60);
        for (value, is_new) in [("one", true), ("two", false)] {
            let args = (["f", value], words::One(ttl));
            assert_eq!(db.eval::<bool>(&INSERT, ["h"], args).await?, is_new);
        }
        assert_eq!(db.hget::<String>("h", "f").await?, "one");
        let args = (["g", "bad"], words::One(Duration::from_millis(u64::MAX)));
        let end = db.eval::<bool>(&INSERT, ["h"], args).await;
        assert!(matches!(end, Err(redis::Error::Database(_))), "{end:?}");
        assert!(!db.hexists("h", "g").await?);

        let long = db.eval::<String>(&GROW, words::One("grown"), ()).await;
        let Err(redis::Error::Unknown { name, why }) = long else {
            panic!("told as if it had not run: {:?}", long.err())
        };
        let miss = Fault::Miss(Miss::Long);
        assert_eq!((name.as_str(), why), ("EVAL", Some(miss)));
        assert_eq!(db.get::<i64>("grown").await?, 1);
        Ok(())
    }
}

#[test]
fn answers() {
    let server = common::Server::start(&[]).expect("Redis");
    let db = common::Server::config(server.port);
    db.run(Answers).expect("worker").expect("answers");
}

struct Sums;

#[dope_fiber::service]
impl Sums {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        for count in 0..130 {
            let text = format!("return {count}{}", " ".repeat(count)).leak();
            db.raw::<()>("SCRIPT", ["LOAD", text]).await?;
            let script = redis::Script::new(text);
            let sum = db.eval::<u64>(&script, (), ()).await?;
            assert_eq!(sum, count as u64);
        }
        let told: String = db.raw("INFO", ["commandstats"]).await?;
        let is_known = told.contains("cmdstat_evalsha:calls=130,");
        assert!(is_known && !told.contains("cmdstat_eval:"), "{told}");
        Ok(())
    }
}

#[test]
fn sums() {
    let server = common::Server::start(&[]).expect("Redis");
    let db = common::Server::config(server.port);
    db.run(Sums).expect("worker").expect("sums");
}
