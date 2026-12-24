pub mod common;

use std::{io, net, num, time};

const HELD: time::Duration = time::Duration::from_millis(30);
const LONG: time::Duration = time::Duration::from_secs(20);

#[derive(Clone, Copy, Debug, PartialEq)]
enum What {
    Get,
    Reads,
    Incr,
    Both,
    Script,
    Take,
    Put,
    First,
    Second,
    Pair,
}

impl What {
    fn is_kept(self) -> bool {
        !matches!(self, Self::Get | Self::Reads | Self::Pair)
    }

    fn names(self) -> &'static [&'static str] {
        match self {
            Self::Both => &["MULTI"],
            Self::Script => &["EVALSHA", "EVAL"],
            Self::Take => &["GETDEL"],
            Self::Put => &["SET"],
            _ => &["INCR"],
        }
    }
}

struct Work<'a> {
    relay: &'a dope_test::Relay,
    what: What,
    cut: dope_test::Cut,
}

#[dope_fiber::service]
impl Work<'_> {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        use dope_fiber::several::TryJoin;
        use redis::command::get;
        const SCRIPT: redis::Script = redis::Script::new("return redis.call('INCR', KEYS[1])");
        db.ping().await?;
        let limit = self.cut.limit(LONG);
        self.relay.cut(self.cut);
        match self.what {
            What::Get => db.get::<i64>("n").timeout(limit).await.map(drop),
            What::Reads => {
                let both = db.multi((get::<i64>("n"), get::<Option<i64>>("m")));
                both.timeout(limit).await.map(drop)
            }
            What::Incr => db.incr("n").timeout(limit).await.map(drop),
            What::Both => {
                use redis::command::incr;
                let both = db.multi((get::<i64>("n"), incr("n")));
                both.timeout(limit).await.map(drop)
            }
            What::Script => {
                let next = db.eval::<i64>(&SCRIPT, ["n"], ());
                next.timeout(limit).await.map(drop)
            }
            What::Take => db.getdel::<i64>("n").timeout(limit).await.map(drop),
            What::Put => {
                let big = "7".repeat(8 << 20);
                db.set("n", &big).timeout(limit).await
            }
            What::First => {
                let both = (db.incr("n"), db.get::<i64>("n")).try_join();
                both.timeout(limit).await.map(drop)
            }
            What::Second => {
                let both = (db.get::<i64>("n"), db.incr("n")).try_join();
                both.timeout(limit).await.map(drop)
            }
            What::Pair => {
                let both = (db.get::<i64>("n"), db.exists(&["n"])).try_join();
                both.timeout(limit).await.map(drop)
            }
        }
    }
}

struct Stage {
    _server: common::Server,
    relay: dope_test::Relay,
    admin: net::TcpStream,
    came: usize,
    counts: (usize, usize),
}

impl Stage {
    fn start() -> io::Result<Self> {
        let server = common::Server::start(&[])?;
        let mut stage = Self {
            relay: dope_test::Relay::start(server.port)?,
            admin: net::TcpStream::connect(("127.0.0.1", server.port))?,
            _server: server,
            came: 0,
            counts: (0, 0),
        };
        assert_eq!(stage.ask("AUTH a:b")?, "+OK");
        Ok(stage)
    }

    fn ask(&mut self, line: &str) -> io::Result<String> {
        use std::io::{BufRead as _, BufReader, Read as _, Write as _};
        self.admin.write_all(format!("{line}\r\n").as_bytes())?;
        let mut input = BufReader::new(&self.admin);
        let mut head = String::new();
        input.read_line(&mut head)?;
        let head = head.trim_end();
        let Some(Ok(size @ 0..)) = head.strip_prefix('$').map(str::parse::<i64>) else {
            return Ok(head.into());
        };
        let mut text = vec![0; size as usize + 2];
        input.read_exact(&mut text)?;
        text.truncate(size as usize);
        Ok(String::from_utf8(text).expect("text"))
    }

    fn run(
        &mut self,
        what: What,
        cut: dope_test::Cut,
    ) -> io::Result<(Result<(), redis::Error>, bool)> {
        self.relay.open();
        assert_eq!(self.ask("SCRIPT FLUSH")?, "+OK");
        assert_eq!(self.ask("SET n 1")?, "+OK");
        let mut config = common::Server::config(self.relay.port);
        config.max_connections = Some(num::NonZeroU32::MIN);
        let work = Work {
            relay: &self.relay,
            what,
            cut,
        };
        let end = config.run(work).expect("worker");
        self.came = self.relay.came();
        self.counts = self.relay.counts();
        self.relay.open();
        while !self.ask("INFO clients")?.contains("connected_clients:1\r") {}
        Ok((end, self.ask("GET n")? != "1"))
    }

    fn held(&mut self, what: What, count: usize, came: usize) -> io::Result<bool> {
        let mut limit = time::Duration::from_millis(10);
        loop {
            let judged = self.judge(what, dope_test::Cut::Hold(count, limit))?;
            if self.came >= came {
                return Ok(judged.is_some());
            }
            limit *= 2;
        }
    }

    fn judge(&mut self, what: What, cut: dope_test::Cut) -> io::Result<Option<bool>> {
        let (end, ran) = self.run(what, cut)?;
        match end {
            Ok(()) => assert_eq!(ran, what.is_kept(), "{what:?} {cut:?}"),
            Err(error) if error.is_unavailable() => {
                assert!(!ran, "{what:?} {cut:?}: {error}");
            }
            Err(redis::Error::Unknown { name, .. }) => {
                assert!(what.is_kept(), "{what:?} {cut:?}");
                let is_known = what.names().contains(&name.as_str());
                assert!(is_known, "{what:?} {cut:?}: {name:?}");
                return Ok(Some(ran));
            }
            Err(error) => panic!("{what:?} {cut:?}: {error}"),
        }
        Ok(None)
    }
}

#[test]
fn bytes() -> io::Result<()> {
    let mut stage = Stage::start()?;
    for what in [
        What::Get,
        What::Reads,
        What::Incr,
        What::Both,
        What::Script,
        What::Take,
    ] {
        assert_eq!(stage.judge(what, dope_test::Cut::Never)?, None);
        let (up, down) = stage.counts;
        let mut seen = [0; 2];
        for cut in (0..=up)
            .map(dope_test::Cut::Up)
            .chain((0..down).map(dope_test::Cut::Down))
        {
            if let Some(ran) = stage.judge(what, cut)? {
                seen[usize::from(ran)] += 1;
            }
        }
        let is_seen = seen[0] > 0 && seen[1] > 0;
        assert_eq!(is_seen, what.is_kept(), "{what:?} {seen:?}");
    }
    Ok(())
}

#[test]
fn held() -> io::Result<()> {
    let mut stage = Stage::start()?;
    for what in [
        What::Get,
        What::Reads,
        What::Incr,
        What::Both,
        What::Script,
        What::Take,
        What::First,
        What::Second,
        What::Pair,
    ] {
        assert_eq!(stage.judge(what, dope_test::Cut::Never)?, None);
        let (up, _) = stage.counts;
        for count in [0, 1, up - 1] {
            let is_first = what == What::Script && count != up - 1;
            let is_told = stage.held(what, count, if is_first { 1 } else { up })?;
            assert_eq!(is_told, what.is_kept(), "{what:?} {count} of {up}");
        }
        assert_eq!(
            stage.judge(what, dope_test::Cut::Hold(up, LONG))?,
            None,
            "{what:?}"
        );
    }
    Ok(())
}

#[test]
fn long() -> io::Result<()> {
    let mut stage = Stage::start()?;
    assert_eq!(stage.judge(What::Put, dope_test::Cut::Never)?, None);
    let (up, down) = stage.counts;
    for cut in [
        dope_test::Cut::Up(0),
        dope_test::Cut::Up(up / 9),
        dope_test::Cut::Hold(up / 9, HELD),
    ] {
        assert_eq!(stage.judge(What::Put, cut)?, None, "{cut:?}");
    }
    assert_eq!(stage.judge(What::Put, dope_test::Cut::Up(up))?, Some(true));
    assert_eq!(
        stage.judge(What::Put, dope_test::Cut::Down(down - 1))?,
        Some(true)
    );
    Ok(())
}

struct Whole;

#[dope_fiber::service]
impl Whole {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        use redis::command::{getdel, ping};
        let big = "x".repeat(4096);
        db.set("big", &big).await?;
        let small = db.most(1024);
        let error = small.get::<String>("big").await.err();
        assert_eq!(error, Some(redis::Error::Long));
        assert_eq!(small.getdel::<String>("big").await?, big);
        db.set("big", &big).await?;
        let both = small.multi((getdel::<String>("big"), ping())).await?;
        assert_eq!(both.0, big);
        let held = db.connection().await?;
        assert_eq!(db.incr("n").timeout(HELD).await, Err(redis::Error::Late));
        const SCRIPT: redis::Script = redis::Script::new("return redis.call('INCR', KEYS[1])");
        let next = db.eval::<i64>(&SCRIPT, ["n"], ()).timeout(HELD).await;
        assert_eq!(next, Err(redis::Error::Late));
        drop(held);
        assert_eq!(db.get::<Option<i64>>("n").await?, None);
        Ok(())
    }
}

#[test]
fn whole() -> Result<(), redis::Error> {
    let server = common::Server::start(&[]).expect("Redis");
    let mut config = common::Server::config(server.port);
    config.max_connections = Some(num::NonZeroU32::MIN);
    config.run(Whole).expect("worker")
}
