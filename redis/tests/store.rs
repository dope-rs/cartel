pub mod common;

use dope::timer;
use dope_fiber::resource::store;

type Keys = <redis::Database as store::Behind<i32>>::Keys;
type Mark = <redis::Database as store::Behind<i32>>::Mark;

const LIFE: timer::Span = timer::Span::ms(400);
const LONG: std::time::Duration = std::time::Duration::from_secs(10);

fn keys(db: redis::Database, name: &str) -> Keys {
    <redis::Database as store::Store<i32>>::keys(db, name)
}

#[dope_fiber::fiber]
async fn remove(keys: &Keys, key: i32) -> Result<(), redis::Error> {
    <redis::Database as store::Store<i32>>::remove(keys, &key).await
}

fn is_heard(keys: &Keys) -> bool {
    <redis::Database as store::Behind<i32>>::is_heard(keys)
}

fn news(keys: &Keys) -> Option<Option<i32>> {
    use dope_fiber::resource::store::News;
    match <redis::Database as store::Behind<i32>>::news(keys)? {
        News::Gone(key) => Some(Some(key)),
        News::Lost => Some(None),
    }
}

#[dope_fiber::fiber]
async fn read(keys: &Keys, key: i32) -> store::Read<Mark> {
    <redis::Database as store::Behind<i32>>::read(keys, &key).await
}

fn fill(keys: &Keys, mark: Mark, text: &str) -> impl dope_fiber::Op<Output = ()> {
    <redis::Database as store::Behind<i32>>::fill(keys, mark, text.as_bytes(), LIFE)
}

#[dope_fiber::fiber]
async fn vacant(keys: &Keys, key: i32) -> Mark {
    match read(keys, key).await {
        store::Read::Vacant(mark) => mark,
        store::Read::Found(text, _) => panic!("{key} is {:?}", text.escape_ascii()),
        store::Read::Away => panic!("no Redis"),
    }
}

#[dope_fiber::fiber]
async fn found(keys: &Keys, key: i32) -> (String, timer::Span) {
    match read(keys, key).await {
        store::Read::Found(text, left) => (String::from_utf8(text).expect("text"), left),
        store::Read::Vacant(_) => panic!("{key} is not there"),
        store::Read::Away => panic!("no Redis"),
    }
}

#[dope_fiber::fiber]
async fn heard(keys: &Keys) -> Option<i32> {
    loop {
        if let Some(news) = news(keys) {
            return news;
        }
        dope_fiber::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}

#[dope_fiber::fiber]
async fn until(keys: &Keys, is_on: bool) -> std::time::Duration {
    let begun = std::time::Instant::now();
    while is_heard(keys) != is_on {
        assert!(begun.elapsed() < LONG, "never {is_on}");
        dope_fiber::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    begun.elapsed()
}

fn run<S>(port: u16, service: S)
where
    S: dope_fiber::Service<Input = redis::Database, Output = Result<(), redis::Error>>,
{
    use dope::native::Engine;
    let config = common::Server::config(port);
    let end = service.run::<Engine, common::Told, 8>(&config);
    end.expect("worker").expect("answers");
}

/// what Redis has said until now is heard: its next answer comes behind it
#[dope_fiber::fiber]
async fn settle(keys: &Keys) {
    vacant(keys, -1).await;
}

/// the connection on which Redis tells
#[dope_fiber::fiber]
async fn told(db: redis::Database) -> Result<Vec<String>, redis::Error> {
    let clients: String = db.raw("CLIENT", ["LIST"]).await?;
    let lines = clients.lines().filter(|line| line.contains(" flags=t "));
    let ids = lines.filter_map(|line| line.strip_prefix("id=")?.split(' ').next());
    Ok(ids.map(String::from).collect())
}

struct Marks;

#[dope_fiber::service]
impl Marks {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        let (one, two) = (keys(db, "item"), keys(db, "item"));
        let (old, same) = (vacant(&one, 7).await, vacant(&two, 7).await);
        let placed: Vec<u8> = db.get("item:7").await?;
        assert_eq!((placed.len(), placed[0]), (17, 0xff));
        fill(&two, same, "one").await;
        let (text, left) = found(&one, 7).await;
        assert!(text == "one" && left <= LIFE && left > timer::Span::ms(200));
        fill(&one, old, "late").await;
        assert_eq!(
            found(&two, 7).await.0,
            "one",
            "who comes second writes nothing"
        );

        let late = vacant(&one, 8).await;
        remove(&two, 8).await?;
        let next = vacant(&two, 8).await;
        fill(&one, late, "old").await;
        fill(&two, next, "new").await;
        assert_eq!(found(&one, 8).await.0, "new", "read before the removal");
        let late = vacant(&one, 9).await;
        remove(&two, 9).await?;
        fill(&one, late, "old").await;
        vacant(&two, 9).await;

        db.set("item:3", "for ever").await?;
        let (text, left) = found(&one, 3).await;
        assert_eq!((text.as_str(), left), ("for ever", timer::Span::NEVER));
        // Redis counts whole milliseconds, and a key lives through its last one
        dope_fiber::time::sleep(std::time::Duration::from_millis(LIFE.get() + 1)).await;
        vacant(&one, 7).await;

        let big = "7".repeat(1 << 20);
        let mark = vacant(&one, 4).await;
        fill(&one, mark, &big).await;
        assert!(found(&two, 4).await.0 == big);
        db.lpush("item:5", &["a list"]).await?;
        assert!(matches!(read(&one, 5).await, store::Read::Away));
        remove(&one, 5).await?;
        vacant(&one, 5).await;
        Ok(())
    }
}

#[test]
fn mark() {
    let server = common::Server::start(&[]).expect("Redis");
    run(server.port, Marks);
}

struct Changes;

#[dope_fiber::service]
impl Changes {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        let (one, two, other) = (keys(db, "item"), keys(db, "item"), keys(db, "user"));
        assert!(!is_heard(&one));
        let all = (read(&one, 1), read(&one, 2), read(&two, 1), read(&other, 1));
        let (a, b, c, d) = all.join().await;
        for read in [a, b, c, d] {
            assert!(matches!(read, store::Read::Vacant(_)));
        }
        assert!(is_heard(&one) && is_heard(&two) && is_heard(&other));
        assert_eq!(
            told(db).await?.len(),
            1,
            "one connection for all of a worker"
        );
        assert!(news(&one).is_none() && news(&two).is_none() && news(&other).is_none());

        db.del(&["item:1"]).await?;
        for keys in [&one, &two] {
            assert_eq!(heard(keys).await, Some(1), "changed from outside");
        }
        db.del(&["item:1"]).await?;
        db.set("item:50", "nobody has read it").await?;
        remove(&one, 2).await?;
        remove(&one, 2).await?;
        settle(&other).await;
        for keys in [&one, &two] {
            assert_eq!(news(keys), Some(Some(2)), "changed here");
            assert_eq!(news(keys), None, "told once, until it is read again");
        }

        let mark = vacant(&one, 3).await;
        fill(&one, mark, "three").await;
        settle(&other).await;
        assert_eq!(news(&one), None, "its own fill is no news");
        db.set("item:3", "another").await?;
        assert_eq!(heard(&one).await, Some(3));
        assert_eq!(found(&one, 3).await.0, "another");
        assert_eq!(heard(&two).await, Some(3));

        let mark = vacant(&two, 4).await;
        fill(&two, mark, "four").await;
        assert_eq!(heard(&two).await, Some(4), "its time is over");
        settle(&other).await;
        while news(&one).is_some() {}

        db.raw::<()>("FLUSHALL", ()).await?;
        for keys in [&one, &two, &other] {
            assert_eq!(heard(keys).await, None, "all of it");
        }
        let far = "x".repeat(5_000);
        let long = <redis::Database as store::Store<String>>::keys(db, "far");
        let end = <redis::Database as store::Behind<String>>::read(&long, &far).await;
        assert!(
            matches!(end, store::Read::Away),
            "a key too long to be told"
        );
        Ok(())
    }
}

/// a change is a `DEL`, whoever says it; only he hears who has read the key
#[test]
fn change() {
    let server = common::Server::start(&[]).expect("Redis");
    run(server.port, Changes);
}

struct Full;

#[dope_fiber::service]
impl Full {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        use std::collections::BTreeSet;
        const COUNT: i32 = 200;
        let one = keys(db, "item");
        let text = "x".repeat(2_000);
        for key in 0..COUNT {
            db.set(&format!("item:{key}"), &text).await?;
            found(&one, key).await;
        }
        let memory: String = db.info(Some(b"memory")).await?;
        let used = memory
            .lines()
            .find_map(|line| line.strip_prefix("used_memory:"));
        db.config_set(&[("maxmemory-policy", "allkeys-random")])
            .await?;
        db.config_set(&[("maxmemory", used.expect("a number"))])
            .await?;
        for key in COUNT..COUNT + 60 {
            let mark = vacant(&one, key).await;
            fill(&one, mark, &text).await;
        }
        db.config_set(&[("maxmemory", "0")]).await?;
        settle(&one).await;
        let mut heard = BTreeSet::new();
        while let Some(news) = news(&one) {
            heard.extend(news);
        }
        let mut gone = 0;
        for key in 0..COUNT {
            if db.exists(&[&format!("item:{key}")]).await? == 0 {
                assert!(
                    heard.contains(&key),
                    "{key} is thrown out and nobody says so"
                );
                gone += 1;
            }
        }
        assert!(gone > 10, "{gone} thrown out");
        Ok(())
    }
}

/// a full Redis throws out what we hold, also while it serves us
#[test]
fn full() {
    let server = common::Server::start(&[]).expect("Redis");
    run(server.port, Full);
}

struct Broken;

#[dope_fiber::service]
impl Broken {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        let one = keys(db, "item");
        let mark = vacant(&one, 7).await;
        fill(&one, mark, "one").await;
        for _ in 0..2 {
            let [id] = &*told(db).await? else {
                panic!("one connection")
            };
            db.raw::<u64>("CLIENT", ["KILL", "ID", id]).await?;
            until(&one, false).await;
            assert_eq!(heard(&one).await, None);
            assert!(matches!(read(&one, 7).await, store::Read::Away));
            assert!(until(&one, true).await < std::time::Duration::from_secs(3));
            assert_eq!(news(&one), None);
            found(&one, 7).await;
            db.set("item:7", "two").await?;
            assert_eq!(heard(&one).await, Some(7), "it is told again");
        }
        common::Told::take();
        let rule = ["SETUSER", "default", "-set"];
        db.raw::<()>("ACL", rule).await?;
        for _ in 0..2 {
            assert!(matches!(read(&one, 8).await, store::Read::Away));
            assert!(is_heard(&one), "the connection stands");
        }
        let rule = ["SETUSER", "default", "+set", "-client|tracking"];
        db.raw::<()>("ACL", rule).await?;
        vacant(&one, 8).await;
        let ids = told(db).await?;
        db.raw::<u64>("CLIENT", ["KILL", "ID", &ids[0]]).await?;
        until(&one, false).await;
        for _ in 0..2 {
            let begun = std::time::Instant::now();
            assert!(matches!(read(&one, 8).await, store::Read::Away));
            assert!(
                begun.elapsed() < std::time::Duration::from_millis(100),
                "nobody waits"
            );
        }
        let (begun, mut said) = (std::time::Instant::now(), String::new());
        while !(said.contains("'set'") && said.contains("tracking")) {
            assert!(begun.elapsed() < LONG, "{said}");
            dope_fiber::time::sleep(std::time::Duration::from_millis(5)).await;
            said += &common::Told::take().concat();
        }
        let rule = ["SETUSER", "default", "+client|tracking"];
        db.raw::<()>("ACL", rule).await?;
        until(&one, true).await;
        vacant(&one, 8).await;
        Ok(())
    }
}

#[test]
fn broken() {
    let server = common::Server::start(&[]).expect("Redis");
    run(server.port, Broken);
}

struct Quiet<'a>(&'a dope_test::Relay);

#[dope_fiber::service]
impl Quiet<'_> {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        let one = keys(db, "item");
        vacant(&one, 7).await;
        dope_fiber::time::sleep(std::time::Duration::from_millis(2_500)).await;
        assert!(is_heard(&one), "it has said that it lives");
        self.0.hold(0);
        let passed = until(&one, false).await.as_millis();
        assert!((900..3_500).contains(&passed), "{passed} ms");
        self.0.open();
        until(&one, true).await;
        self.0.hold(0);
        let begun = std::time::Instant::now();
        while is_heard(&one) {
            assert!(matches!(read(&one, 8).await, store::Read::Away));
        }
        let passed = begun.elapsed().as_millis();
        assert!(passed < 2_500, "{passed} ms, and it was asked");
        self.0.open();
        until(&one, true).await;
        Ok(())
    }
}

/// a Redis that is silent, asked or not, is one that does not tell
#[test]
fn quiet() {
    let server = common::Server::start(&[]).expect("Redis");
    let relay = dope_test::Relay::start(server.port).expect("relay");
    run(relay.port, Quiet(&relay));
}

struct Away(u16);

#[dope_fiber::service]
impl Away {
    async fn serve(&mut self, db: redis::Database) -> Result<(), redis::Error> {
        let one = keys(db, "item");
        for most in [1_500, 50, 50] {
            let begun = std::time::Instant::now();
            assert!(matches!(read(&one, 7).await, store::Read::Away));
            let passed = begun.elapsed().as_millis();
            assert!(passed < most, "{passed} of {most} ms");
        }
        assert!(remove(&one, 7).await.is_err());
        for _ in 0..2 {
            let server = common::Server::on(self.0, &[]).expect("Redis");
            until(&one, true).await;
            while news(&one).is_some() {}
            vacant(&one, 7).await;
            drop(server);
            until(&one, false).await;
            assert_eq!(
                heard(&one).await,
                None,
                "it went with all that was read there"
            );
        }
        Ok(())
    }
}

/// a Redis that comes later, and one that begins again
#[test]
fn away() {
    use dope_test::Server;
    let [port] = Server::free().expect("port").map(|addr| addr.port());
    run(port, Away(port));
}
