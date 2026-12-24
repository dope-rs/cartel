pub mod common;

use redis::wire;

struct Whole;

impl redis::Shape for Whole {
    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, redis::Error> {
        reply.skip()?;
        Ok(Self)
    }
}

struct Ends<'a>(common::Peer, &'a [(Vec<u8>, usize)]);

#[dope_fiber::service]
impl Ends<'_> {
    async fn serve(&mut self, db: redis::Database) {
        let send = [
            common::Play::wire("GET", &["a"]),
            common::Play::wire("GET", &["b"]),
        ]
        .concat();
        for (bytes, chunk) in self.1 {
            let all = [bytes.as_slice(), b":42\r\n"].concat();
            let (one, two, ()) = (
                db.get::<Whole>("a"),
                db.get::<i64>("b"),
                self.0.reply(&send, &all, *chunk),
            )
                .join()
                .await;
            assert!(one.is_ok() && two == Ok(42), "{}", bytes.escape_ascii());
        }
    }
}

fn ends(all: &[(Vec<u8>, usize)]) {
    common::Play::run(Ends(common::Peer::default(), all));
}

struct Fails<'a>(common::Peer, &'a [u8], usize);

#[dope_fiber::service]
impl Fails<'_> {
    async fn serve(&mut self, db: redis::Database) -> Result<Whole, redis::Error> {
        let send = common::Play::wire("GET", &["a"]);
        let reply = self.0.reply(&send, self.1, self.2);
        let (end, ()) = (db.get("a"), reply).join().await;
        end
    }
}

fn fails(bytes: &[u8], chunk: usize) -> Option<usize> {
    use redis::Fault;
    match common::Play::run(Fails(common::Peer::default(), bytes, chunk)) {
        Err(redis::Error::Fault(Fault::Broken(at))) => Some(at),
        _ => None,
    }
}

#[test]
fn heads() {
    let bytes = b"|1\r\n+k\r\n*1\r\n_\r\n*2\r\n~1\r\n%1\r\n=7\r\ntxt:abc\r\n(99999999999999999999\r\n*8\r\n_\r\n#t\r\n#f\r\n:+7\r\n,-1.5\r\n+x\r\n-ERR\r\n!3\r\na\0b\r\n";
    let mut reply = wire::Reply::new(bytes);
    for value in [
        wire::Item::List(2),
        wire::Item::List(1),
        wire::Item::Map(1),
        wire::Item::Text(b"abc"),
        wire::Item::Big(b"99999999999999999999"),
        wire::Item::List(8),
        wire::Item::Nil,
        wire::Item::Boolean(true),
        wire::Item::Boolean(false),
        wire::Item::Integer(7),
        wire::Item::Double(-1.5, b"-1.5"),
        wire::Item::Text(b"x"),
        wire::Item::Error(b"ERR"),
        wire::Item::Error(b"a\0b"),
    ] {
        assert_eq!(reply.next(), Ok(value));
    }
    assert!(reply.is_done());
    ends(&[1, 2, 3, 7, 99].map(|chunk| (bytes.to_vec(), chunk)));
}

#[test]
fn bare() {
    use redis::command::Command;
    let all = [b"-\r\n".as_slice(), b"!0\r\n\r\n", b"+\r\n", b"$0\r\n\r\n"];
    for bytes in all {
        let text = match wire::Reply::new(bytes).next() {
            Ok(wire::Item::Error(text) | wire::Item::Text(text)) => text,
            other => panic!("{other:?}"),
        };
        assert_eq!(text, b"");
    }
    let end = Command::<(), i64, false>::read(b"-\r\n");
    assert!(matches!(end, Err(redis::Error::Database(report)) if report.message().is_empty()));
    ends(&all.map(|bytes| (bytes.to_vec(), 1)));
}

#[test]
fn invalid() {
    let mut missed = Vec::new();
    for bytes in [
        b".".as_slice(),
        b"+a\n",
        b"+x\rz",
        b"_x\r\n",
        b"#1\r\n",
        b":\r\n",
        b":-\r\n",
        b":9223372036854775808\r\n",
        b":1x\r\n",
        b",\xff\r\n",
        b",1.2x\r\n",
        b"(+\r\n",
        b"(-1a\r\n",
        b"$?\r\n",
        b"*?\r\n",
        b"*-1\r\n",
        b"$-1\r\n",
        b"!+-1\r\n",
        b"~-1\r\n",
        b"=-1\r\n",
        b"=3\r\nabc\r\n",
        b"$2\r\nabX\n",
        b"!1\r\nx\rx",
        b"$18446744073709551614\r\n",
        b"*18446744073709551616\r\n",
        b"%9223372036854775808\r\n",
        b"|9223372036854775808\r\n",
        b"*2\r\n*18446744073709551615\r\n",
        b"*3\r\n|9223372036854775807\r\n",
    ] {
        if fails(bytes, 99).is_none() {
            missed.push(("lane", bytes));
        }
        if wire::Reply::new(bytes).skip().is_ok() {
            missed.push(("skip", bytes));
        }
    }
    for bytes in [
        b"".as_slice(),
        b"=",
        b"+x\r",
        b"$3\r\nxx",
        b"$1\r\nx\r",
        b"=4\r\nxxxx\r\n",
        b"|1\r\n+k\r\n",
    ] {
        if wire::Reply::new(bytes).next().is_ok() {
            missed.push(("next", bytes));
        }
    }
    assert!(missed.is_empty(), "{missed:?}");
    assert!(wire::Reply::new(b"*2\r\n:0\r\n").skip().is_err());
}

#[test]
fn depth() {
    let mut bytes = b"*1\r\n".repeat(100_000);
    bytes.extend_from_slice(b":1\r\n:2\r\n");
    let mut reply = wire::Reply::new(&bytes);
    assert_eq!(reply.skip(), Ok(()));
    assert_eq!(reply.next(), Ok(wire::Item::Integer(2)));
    let deep = [b"*1\r\n".repeat(10_000).as_slice(), b":1\r\n"].concat();
    ends(&[(deep, usize::MAX)]);
}

#[test]
fn offset() {
    for (bytes, at) in [
        (b"*2\r\n:12x\r\n".as_slice(), 7),
        (b"*1\r\n%9223372036854775808\r\n", 5),
        (b"$2\r\nab\rX", 7),
        (b":2\r!", 3),
        (b"+ok\n", 3),
        (b"*+1\r\n", 1),
        (b"$-2\r\n", 1),
        (b"|1\r\n!x\r\n", 5),
        (b">1\r\n:1\r\n", 0),
        // what stands before it has gone to its asker
        (b"*1\r\n>1\r\n:1\r\n", 0),
        (b"|0\r\n>1\r\n:1\r\n", 0),
    ] {
        assert_eq!(fails(bytes, 99), Some(at), "{}", bytes.escape_ascii());
    }
    assert_eq!(
        fails(b"$0\r\n\rx", 1),
        Some(0),
        "the end came in two pieces"
    );
}

fn build(dice: &mut dope_test::Dice, depth: usize, out: &mut Vec<u8>) {
    let atoms: &[&[u8]] = &[
        b"+OK\r\n",
        b"-ERR x\r\n",
        b":-8\r\n",
        b"$4\r\nx\r\n\0\r\n",
        b"_\r\n",
        b",inf\r\n",
        b"#t\r\n",
        b"!2\r\nxx\r\n",
        b"=4\r\ntxt:\r\n",
        b"(-98765432101234567890\r\n",
        b"$12\r\n0123456789ab\r\n",
        b"$007\r\n1234567\r\n",
        b"*0\r\n",
    ];
    let groups: &[(&[u8], usize)] = &[
        (b"*3\r\n", 3),
        (b"%2\r\n", 4),
        (b"~1\r\n", 1),
        (b"|1\r\n", 3),
        (b"*11\r\n", 11),
    ];
    if depth == 0 || dice.roll(2) == 0 {
        out.extend_from_slice(dice.pick(atoms));
    } else {
        let (start, count) = dice.pick(groups);
        out.extend_from_slice(start);
        for _ in 0..count {
            build(dice, depth - 1, out);
        }
    }
}

#[test]
fn pieces() {
    let mut dice = dope_test::Dice(0xabc0_5432_fedc_1234);
    let mut all = Vec::new();
    for _ in 0..256 {
        let mut bytes = Vec::new();
        build(&mut dice, 3, &mut bytes);
        let chunk = [1 + dice.roll(23), usize::MAX][dice.roll(2)];
        let whole = [bytes.as_slice(), b":42\r\n"].concat();
        let mut reply = wire::Reply::new(&whole);
        assert_eq!(reply.skip(), Ok(()));
        assert_eq!(reply.next(), Ok(wire::Item::Integer(42)));
        all.push((bytes, chunk));
    }
    all.chunks(8).for_each(ends);
}
