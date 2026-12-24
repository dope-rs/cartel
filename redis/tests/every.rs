pub mod common;

use redis::{command, words};
use std::{fmt, io, net, time};

type Texts = Vec<String>;
type Pairs<T> = Vec<(String, T)>;
type Entries = Pairs<Pairs<String>>;

const STATE: &[&str] = &[
    "FLUSHALL",
    "SET s one",
    "SET n 7",
    "SET f 1.5",
    "SET t v PX 100000",
    "HSET h a 1 b x",
    "HSET deep a 1 b 2",
    "RPUSH l a b c",
    "SADD m a b",
    "ZADD z 1.5 ada -7 bob inf top",
    "GEOADD g 13.361389 38.115556 Palermo 15.087269 37.502669 Catania",
    "SETBIT bits 7 1",
    "PFADD pf a b",
    "XADD x 1-1 a 1 b 2",
    "XADD x 2-1 c 3",
    "XGROUP CREATE x grp 0",
    "XGROUP CREATE x end $",
    "ACL SETUSER bob on >pw ~* +@all",
];

/// how long the first reply is, in RESP2 and in RESP3
fn size(bytes: &[u8]) -> Option<usize> {
    let end = bytes.windows(2).position(|two| two == b"\r\n")? + 2;
    let count = str::from_utf8(&bytes[1..end - 2]).ok()?.parse::<usize>();
    let parts = match (bytes[0], count) {
        (b'$' | b'!' | b'=', Ok(count)) => {
            let end = end + count + 2;
            return (bytes.len() >= end).then_some(end);
        }
        (b'*' | b'~' | b'>', Ok(count)) => count,
        (b'%', Ok(count)) => 2 * count,
        _ => 0,
    };
    (0..parts).try_fold(end, |at, _part| Some(at + size(bytes.get(at..)?)?))
}

/// a socket that asks one thing at a time
struct Peer(net::TcpStream);

impl Peer {
    fn open(port: u16, version: &str) -> io::Result<Self> {
        let mut peer = Self(net::TcpStream::connect(("127.0.0.1", port))?);
        let hello = peer.say(&["HELLO", version, "AUTH", "default", "a:b"])?;
        assert!(hello.starts_with(b"%") || hello.starts_with(b"*"));
        Ok(peer)
    }

    fn say(&mut self, words: &[&str]) -> io::Result<Vec<u8>> {
        let mut text = format!("*{}\r\n", words.len());
        for word in words {
            use std::fmt::Write as _;
            let _ = write!(text, "${}\r\n{word}\r\n", word.len());
        }
        self.ask(text.as_bytes())
    }

    fn ask(&mut self, bytes: &[u8]) -> io::Result<Vec<u8>> {
        use std::io::{Read as _, Write as _};
        self.0.write_all(bytes)?;
        let mut reply = Vec::new();
        while size(&reply) != Some(reply.len()) {
            let mut part = [0; 1 << 16];
            let count = self.0.read(&mut part)?;
            assert_ne!(count, 0, "Redis hung up");
            reply.extend_from_slice(&part[..count]);
        }
        Ok(reply)
    }
}

/// one server that speaks both words
struct Table {
    two: Peer,
    three: Peer,
    wrong: Vec<String>,
}

impl Table {
    /// what each word of the server is read to, each asked of the same state
    fn both<W, R>(&mut self, call: impl Into<command::Held<W, R>>) -> [Result<R, redis::Error>; 2]
    where
        W: words::Sequence,
        R: redis::Shape,
    {
        use o3::data::bytes::write::Window;
        let mut text = [0; 1 << 10];
        let mut out = Window::new(&mut text);
        call.into().write(&mut out).expect("words");
        let count = out.count();
        [&mut self.two, &mut self.three].map(|peer| {
            for words in STATE {
                let words: Vec<_> = words.split(' ').collect();
                let reply = peer.say(&words).expect("state");
                assert!(!reply.starts_with(b"-"), "{words:?}");
            }
            let mut reply = peer.ask(&text[..count]).expect("a reply");
            // the two nulls of RESP2, which a connection of ours never hears
            for null in [b"$-1\r\n", b"*-1\r\n"] {
                while let Some(at) = reply.windows(5).position(|part| part == null) {
                    reply.splice(at..at + 5, *b"_\r\n");
                }
            }
            redis::Command::<W, R>::read(&reply)
        })
    }

    #[track_caller]
    fn is<W, R>(&mut self, call: impl Into<command::Held<W, R>>, want: R)
    where
        W: words::Sequence,
        R: redis::Shape + fmt::Debug + PartialEq,
    {
        let want = Ok(want);
        for (word, found) in ["RESP2", "RESP3"].iter().zip(self.both(call)) {
            if found != want {
                use std::panic::Location;
                let line = Location::caller().line();
                self.wrong
                    .push(format!("{line} {word}: {found:?}, not {want:?}"));
            }
        }
    }

    /// a statement that says no more than that it is done
    #[track_caller]
    fn done<W: words::Sequence>(&mut self, call: impl Into<command::Held<W, ()>>) {
        self.is(call, ());
    }
}

fn texts(words: &[&str]) -> Texts {
    words.iter().map(|word| (*word).into()).collect()
}

fn pairs<T: Copy>(words: &[(&str, T)]) -> Pairs<T> {
    let words = words.iter();
    words
        .map(|(name, value)| ((*name).into(), *value))
        .collect()
}

fn named(words: &[(&str, &str)]) -> Pairs<String> {
    let words = words.iter();
    words
        .map(|(name, value)| ((*name).into(), (*value).into()))
        .collect()
}

/// a row as an author writes it, without a word about how it lies
#[derive(redis::Shape, Debug, PartialEq)]
struct Row(String, f64);

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(flat)]
struct Flat {
    user: String,
    score: f64,
}

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(map)]
struct Hash {
    a: i64,
    b: Option<String>,
    none: Option<String>,
}

fn strings(table: &mut Table) {
    use redis::command::{
        append, decr, get, getdel, getset, incr, incrby, incrbyfloat, mget, mset, set, set_nx,
        set_px, strlen,
    };
    type Maybe = Option<String>;
    table.is(get("s"), Some("one".to_owned()));
    table.is(get::<Maybe>("none"), None);
    table.is(get("n"), 7_i64);
    table.is(get("f"), 1.5_f64);
    table.done(set("s", "two"));
    table.is(
        mget::<Vec<Maybe>>(&["s", "none"]),
        vec![Some("one".into()), None],
    );
    table.is(mget(&["none", "n"]), [None, Some(7_i64)]);
    table.done(mset(&[("a", 1), ("b", 2)]));
    table.is(append("s", "x"), 4);
    table.is(strlen("s"), 3);
    table.is(getdel::<Maybe>("s"), Some("one".into()));
    table.is(getdel::<Maybe>("none"), None);
    table.is(getset::<Maybe>("s", "two"), Some("one".into()));
    table.is(getset::<Maybe>("none", "two"), None);
    table.done(set_px("s", "two", time::Duration::from_secs(9)));
    table.is(set_nx("s", "two"), false);
    table.is(set_nx("none", "two"), true);
    table.is(incr("n"), 8);
    table.is(decr("n"), 6);
    table.is(incrby("n", 5), 12);
    table.is(incrbyfloat("f", 0.25), 1.75);
    table.is(incrbyfloat("f", 1e20), 1e20);
}

fn keys(table: &mut Table) {
    use redis::command::{del, dump, exists, persist, pexpire, rename, scan, ttl, unlink};
    let long = time::Duration::from_secs(100);
    table.is(del(&["s", "none"]), 1);
    table.is(exists(&["s", "none"]), 1);
    table.is(unlink(&["s", "none"]), 1);
    table.is(ttl("s"), -1);
    table.is(ttl("t"), 100);
    table.is(ttl("none"), -2);
    table.is(pexpire("s", long), true);
    table.is(pexpire("none", long), false);
    table.is(persist("t"), true);
    table.is(persist("s"), false);
    table.done(rename("s", "s2"));
    for (key, kind) in [("s", "string"), ("none", "none"), ("h", "hash")] {
        use redis::command::type_;
        table.is(type_(key), kind.into());
    }
    table.is(scan(0, Some(b"s"), Some(1_000)), (0, texts(&["s"])));
    table.is(scan(0, Some(b"no*"), Some(1_000)), (0, texts(&[])));
    table.is(dump::<Option<Vec<u8>>>("none"), None);
    for text in table.both(dump::<Vec<u8>>("n")) {
        assert_ne!(text, Ok(vec![]));
    }
}

fn hashes(table: &mut Table) {
    use redis::command::{
        hdel, hexists, hget, hgetall, hincrby, hlen, hmget, hpexpire_xx, hscan_novalues, hset,
        hvals,
    };
    let all = [("a", "1"), ("b", "x")];
    table.is(hmget("h", &["a", "none"]), [Some("1".to_owned()), None]);
    table.is(hmget("none", &["a"]), [None::<String>]);
    table.is(hdel("h", &["a", "none"]), 1);
    table.is(hvals("h"), texts(&["1", "x"]));
    table.is(hvals("none"), texts(&[]));
    table.is(hincrby("h", "a", 5), 6);
    table.is(hget("h", "a"), Some(1_i64));
    table.is(hget::<Option<String>>("h", "none"), None);
    table.is(hset("h", &[("c", "3"), ("a", "2")]), 1);
    table.is(hlen("h"), 2);
    table.is(hexists("h", "a"), true);
    table.is(hexists("h", "none"), false);
    table.is(hgetall("h"), named(&all));
    table.is(hgetall("h"), texts(&["a", "1", "b", "x"]));
    table.is(hgetall("h"), ["a", "1", "b", "x"].map(str::to_owned));
    table.is(
        hgetall("deep"),
        vec![Row("a".into(), 1.0), Row("b".into(), 2.0)],
    );
    let hash = Hash {
        a: 1,
        b: Some("x".into()),
        none: None,
    };
    table.is(hgetall("h"), hash);
    table.is(hgetall("none"), named(&[]));
    table.is(hgetall("none"), texts(&[]));
    let names = texts(&["a", "b"]);
    table.is(hscan_novalues("h", 0, None, Some(9)), (0, names));
    table.is(
        redis::Command::raw("HSCAN", ["h", "0"]),
        (0_u64, named(&all)),
    );
    let words = ["deep", "2", "WITHVALUES"];
    for rows in table.both(redis::Command::raw::<Pairs<u64>>("HRANDFIELD", words)) {
        let mut rows = rows.expect("in any order");
        rows.sort();
        assert_eq!(rows, pairs(&[("a", 1), ("b", 2)]));
    }
    table.is(
        redis::Command::raw("HRANDFIELD", words),
        Both { a: 1, b: 2 },
    );
    let later = time::Duration::from_secs(9);
    match table.both(hpexpire_xx("h", later, &["a", "none"])) {
        [Ok(two), Ok(three)] => assert_eq!([two, three], [[0, -2]; 2]),
        [Err(redis::Error::Database(why)), Err(_)] => {
            let why = why.message();
            assert!(why.starts_with("ERR unknown command"), "Valkey 8: {why}");
        }
        end => panic!("{end:?}"),
    }
}

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(map)]
struct Both {
    a: u64,
    b: u64,
}

fn lists(table: &mut Table) {
    use redis::command::{llen, lpop, lpush, lrange, rpop, rpush};
    table.is(lpush("l", &["z"]), 4);
    table.is(rpush("l", &["y", "z"]), 5);
    table.is(rpop("l", None), Some("c".to_owned()));
    table.is(rpop("l", Some(2)), texts(&["c", "b"]));
    table.is(lpop("l", None), Some("a".to_owned()));
    table.is(lpop("l", Some(1)), Some(texts(&["a"])));
    table.is(lpop::<Option<String>>("none", None), None);
    table.is(lpop::<Option<Texts>>("none", Some(2)), None);
    table.is(rpop::<Option<Texts>>("none", Some(2)), None);
    table.is(llen("l"), 3);
    table.is(lrange("l", 0, -1), texts(&["a", "b", "c"]));
    table.is(lrange("none", 0, -1), texts(&[]));
}

fn sets(table: &mut Table) {
    use redis::command::{sadd, scard, sismember, smembers, srem, sscan};
    table.is(sscan("m", 0, None, Some(9)), (0, texts(&["a", "b"])));
    table.is(sscan("none", 0, None, None), (0, texts(&[])));
    table.is(sadd("m", &["c", "a"]), 1);
    table.is(srem("m", &["a", "none"]), 1);
    table.is(scard("m"), 2);
    table.is(smembers("m"), texts(&["a", "b"]));
    table.is(smembers("none"), texts(&[]));
    table.is(sismember("m", "a"), true);
    table.is(sismember("m", "none"), false);
}

fn sorted(table: &mut Table) {
    use redis::command::{
        zadd, zadd_xx, zcard, zincrby, zrange, zrange_withscores, zrangebyscore, zrank, zrem,
        zrevrange_withscores, zrevrank, zscan, zscore,
    };
    const TOP: f64 = f64::INFINITY;
    table.is(zrem("z", &["ada", "none"]), 1);
    table.is(zcard("z"), 3);
    table.is(zrank("z", "ada"), Some(1));
    table.is(zrank("z", "none"), None);
    table.is(zrevrank("z", "ada"), Some(1));
    table.is(zrevrank("none", "ada"), None);
    table.is(zscore("z", "ada"), Some(1.5));
    table.is(zscore("z", "top"), Some(TOP));
    table.is(zscore("z", "none"), None);
    table.is(zadd("z", &[(2.5, "new"), (1.0, "ada")]), 1);
    table.is(zadd_xx("z", &[(2.5, "new")]), 0);
    table.is(zincrby("z", 0.25, "ada"), 1.75);
    table.is(zrange("z", 0, -1), texts(&["bob", "ada", "top"]));
    table.is(zrange("none", 0, -1), texts(&[]));
    table.is(zrangebyscore("z", -TOP, TOP), texts(&["bob", "ada", "top"]));

    let up = [("bob", -7.0), ("ada", 1.5), ("top", TOP)];
    let down = [("top", TOP), ("ada", 1.5), ("bob", -7.0)];
    table.is(zrange_withscores("z", 0, -1), pairs(&up));
    table.is(zrevrange_withscores("z", 0, -1), pairs(&down));
    let rows = pairs(&up).into_iter();
    let rows: Vec<_> = rows.map(|(user, score)| Flat { user, score }).collect();
    table.is(zrange_withscores("z", 0, -1), rows);
    let rows = pairs(&down).into_iter();
    let rows: Vec<_> = rows.map(|(user, score)| Row(user, score)).collect();
    table.is(zrevrange_withscores("z", 0, -1), rows);
    table.is(zrange_withscores("z", 0, 0), pairs(&[("bob", -7_i64)]));
    let letters = named(&[("bob", "-7"), ("ada", "1.5"), ("top", "inf")]);
    table.is(zrange_withscores("z", 0, -1), letters);
    let letters = ["bob", "-7", "ada", "1.5"];
    table.is(zrange_withscores("z", 0, 1), texts(&letters));
    table.is(zrange_withscores("z", 0, 1), letters.map(str::to_owned));
    let best = ("top".to_owned(), TOP);
    table.is(zrevrange_withscores("z", 0, 0), Row(best.0.clone(), best.1));
    table.is(zrevrange_withscores("z", 0, 0), best);
    table.is(zrange_withscores::<Vec<Flat>>("none", 0, -1), vec![]);
    table.is(zrevrange_withscores::<Vec<Row>>("none", 0, -1), vec![]);

    table.is(zscan("z", 0, None, Some(9)), (0, pairs(&up)));
    table.is(redis::Command::raw("ZSCORE", ["z", "bob"]), "-7".to_owned());
    table.is(
        redis::Command::raw("ZPOPMIN", ["z"]),
        ("bob".to_owned(), -7.0),
    );
    table.is(redis::Command::raw("ZPOPMIN", ["z", "2"]), pairs(&up[..2]));
    table.is(
        redis::Command::raw("ZMSCORE", ["z", "ada", "none"]),
        [Some(1.5), None],
    );
}

fn places(table: &mut Table) {
    use redis::{
        command::{geoadd, geodist, geopos, geosearch},
        words::Unit,
    };
    table.is(geoadd("g", &[(2.35, 48.85, "Paris")]), 1);
    let km = Some(Unit::Km);
    table.is(geodist("g", "Palermo", "Catania", km), Some(166.2742));
    table.is(geodist("g", "Palermo", "nobody", None), None);
    let palermo = (13.361389338970184, 38.1155563954963);
    table.is(
        geopos("g", &["Palermo", "nobody"]),
        vec![Some(palermo), None],
    );
    table.is(geopos("none", &["Palermo"]), vec![None]);
    let near = texts(&["Palermo", "Catania"]);
    table.is(geosearch("g", 15.0, 37.0, 200.0, Unit::Km), near);
    table.is(geosearch("none", 15.0, 37.0, 200.0, Unit::Km), texts(&[]));
}

fn bits(table: &mut Table) {
    use redis::command::{bitcount, bitop, bitpos, getbit, pfadd, pfcount, pfmerge, setbit};
    table.is(bitcount("bits", None), 1);
    table.is(bitcount("bits", Some((0, 0))), 1);
    table.is(getbit("bits", 7), true);
    table.is(getbit("bits", 6), false);
    table.is(setbit("bits", 7, false), true);
    table.is(bitpos("bits", true), 7);
    table.is(bitpos("none", true), -1);
    table.is(bitop("NOT", "bits2", &["bits"]), 1);
    table.is(pfadd("pf", &["c"]), true);
    table.is(pfadd("pf", &["a"]), false);
    table.is(pfcount(&["pf", "none"]), 2);
    table.done(pfmerge("pf2", &["pf"]));
}

#[derive(redis::Shape, Debug, PartialEq)]
struct Pending(u64, Option<String>, Option<String>, Option<Pairs<u64>>);

fn streams(table: &mut Table) {
    use redis::command::{
        xack, xadd, xdel, xgroup_create, xgroup_setid, xlen, xpending, xrange, xreadgroup,
        xrevrange,
    };
    use std::num::NonZeroU64;
    let one = NonZeroU64::new(1);
    let first = ("1-1".to_owned(), named(&[("a", "1"), ("b", "2")]));
    let second = ("2-1".to_owned(), named(&[("c", "3")]));
    let all = vec![first.clone(), second.clone()];
    table.is(xadd("x", "3-1", &[("d", 4)]), b"3-1".to_vec());
    table.is(xdel("x", &["1-1", "9-9"]), 1);
    table.is(xack("x", "grp", &["1-1"]), 0);
    table.is(xlen("x"), 2);
    table.done(xgroup_create("x", "new", "0"));
    table.done(xgroup_setid("x", "grp", "$"));
    table.is(xrange("x", "-", "+", None), all.clone());
    let flat = |(id, _): &(String, Pairs<String>), fields: &[&str]| (id.clone(), texts(fields));
    let rows = vec![
        flat(&first, &["a", "1", "b", "2"]),
        flat(&second, &["c", "3"]),
    ];
    table.is(xrange("x", "-", "+", None), rows);
    table.is(xrange("none", "-", "+", None), Entries::new());
    table.is(xrevrange("x", "+", "-", one), vec![second]);
    table.is(
        xreadgroup("x", "grp", "me", one),
        Some(vec![("x".to_owned(), vec![first])]),
    );
    let news = ("x".to_owned(), all);
    table.is(xreadgroup("x", "grp", "me", None), [news.clone()]);
    table.is(xreadgroup("x", "grp", "me", None), vec![news]);
    table.is(
        xreadgroup::<Option<Pairs<bool>>>("x", "end", "me", None),
        None,
    );
    table.is(xpending("x", "grp"), Pending(0, None, None, None));
}

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(map)]
struct User {
    flags: Texts,
    commands: String,
}

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(lines)]
struct Lines {
    arch_bits: u64,
}

fn host(table: &mut Table) {
    use redis::command::{
        acl_deluser, acl_getuser, acl_setuser, auth, client_getname, client_id, client_kill_addr,
        client_list, client_setname, command_info, config_get, config_resetstat, config_set,
        dbsize, debug_object, info, ping, publish, script_load, select, unwatch, watch,
    };
    table.done(ping());
    table.is(dbsize(), 13);
    table.is(client_getname::<Option<String>>(), None);
    table.done(client_setname("me"));
    table.is(client_getname(), "me".to_owned());
    for list in table.both(client_list()) {
        assert!(list.expect("clients").starts_with(b"id="));
    }
    for id in table.both(client_id()) {
        assert_ne!(id.expect("a number"), 0);
    }
    let limits = named(&[("maxmemory", "0")]);
    table.is(config_get(&["maxmemory"]), limits);
    table.is(config_get(&["maxmemory"]), texts(&["maxmemory", "0"]));
    table.is(config_get(&["nothing"]), named(&[]));
    table.is(client_kill_addr("127.0.0.1:1"), 0);
    table.done(config_set(&[("maxmemory", "0")]));
    table.done(config_resetstat());
    for text in table.both(debug_object("n")) {
        assert!(text.expect("a line").contains("encoding:int"));
    }
    table.is(info(Some(b"server")), Lines { arch_bits: 64 });
    for text in table.both(info::<String>(None)) {
        assert!(text.expect("lines").starts_with("# Server\r\n"));
    }
    table.done(acl_setuser("bob", &["on", ">pw", "~*", "+@all"]));
    for user in table.both(acl_getuser::<User>("bob")) {
        let user = user.expect("bob");
        assert!(user.flags.contains(&"on".into()), "{user:?}");
        assert_eq!(user.commands, "+@all");
    }
    table.is(acl_getuser::<Option<User>>("nobody"), None);
    table.is(acl_deluser(&["bob", "nobody"]), 1);
    let sha = "e0e1f9fabfc9d4800c877a703b823ac0578ff8db";
    table.is(script_load("return 1"), sha.into());
    table.is(command_info(&["get", "nothing"]), [Some(()), None]);
    table.is(publish("ch", "m"), None);
    table.done(watch(&["s"]));
    table.done(unwatch());
    table.done(select(0));
    table.done(auth(Some(b"default"), "a:b"));
}

fn scripts(table: &mut Table) {
    use redis::{Script, command::eval, words::One};
    let ask = |text: &'static str| Script::new(text);
    let number = ask("return 7");
    table.is(eval(&number, (), ()), 7_i64);
    let yes = ask("redis.setresp(3); return true");
    table.is(eval(&yes, (), ()), true);
    table.is(eval(&yes, (), ()), 1_u64);
    let list = ask("return {1, 'a', {2}}");
    table.is(eval(&list, (), ()), (1_i64, "a".to_owned(), [2_u64]));
    let none = ask("return false");
    table.is(eval::<Option<i64>>(&none, (), ()), None);
    let done = ask("return {ok = 'fine'}");
    table.is(eval(&done, (), ()), "fine".to_owned());
    let scores = ask("return redis.call('ZRANGE', 'z', 0, 1, 'WITHSCORES')");
    let rows = pairs(&[("bob", -7.0), ("ada", 1.5)]);
    table.is(eval(&scores, (), ()), rows.clone());
    let hash = ask("return redis.call('HGETALL', KEYS[1])");
    let all = named(&[("a", "1"), ("b", "x")]);
    table.is(eval(&hash, One("h"), ()), all);
    let words = ["z", "0", "1", "WITHSCORES"];
    table.is(redis::Command::raw("ZRANGE", words), rows);
}

/// each command stands in this table: what it says, what the server answers in both of its words, the type, the value
#[test]
fn every() -> io::Result<()> {
    use common::Server;
    let server = Server::start(&["--enable-debug-command", "yes"])?;
    let mut table = Table {
        two: Peer::open(server.port, "2")?,
        three: Peer::open(server.port, "3")?,
        wrong: Vec::new(),
    };
    for part in [
        strings, keys, hashes, lists, sets, sorted, places, bits, streams, host, scripts,
    ] {
        part(&mut table);
    }
    let wrong = table.wrong;
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}
