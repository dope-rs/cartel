pub mod common;

use crate::common::wire;

const PARSE: [&[u8]; 4] = [
    b"P\0\0\0\x46Pick.list\0WITH a AS (DELETE FROM t RETURNING x) SELECT x FROM a\0\0\0D\0\0\0\x0fSPick.list\0",
    b"P\0\0\0\x45Pick.one\0WITH a AS (DELETE FROM t RETURNING x) SELECT x FROM a\0\0\0D\0\0\0\x0eSPick.one\0",
    b"P\0\0\0\x20Pick.read\0SELECT x FROM t\0\0\0D\0\0\0\x0fSPick.read\0",
    wire::SYNC,
];
const LIST: &[u8] =
    b"B\0\0\0\x19\0Pick.list\0\0\x01\0\x01\0\0\0\x01\0\0E\0\0\0\x09\0\0\0\0\0H\0\0\0\x04";
const ONE: &[u8] =
    b"B\0\0\0\x18\0Pick.one\0\0\x01\0\x01\0\0\0\x01\0\0E\0\0\0\x09\0\0\0\0\0H\0\0\0\x04";
const READ: &[u8] =
    b"B\0\0\0\x19\0Pick.read\0\0\x01\0\x01\0\0\0\x01\0\0E\0\0\0\x09\0\0\0\0\0S\0\0\0\x04";
const UNDONE: &[u8] = b"N\0\0\0\x0fC25P01\0Mx\0\0C\0\0\0\x0dROLLBACK\0Z\0\0\0\x05I";
const NULL: &[u8] = b"D\0\0\0\x0a\0\x01\xff\xff\xff\xff";

#[derive(pg::Table)]
#[table("t")]
pub struct Pick {
    pub x: String,
}

#[pg::queries]
impl Pick {
    fn list() -> Vec<String> {
        "WITH a AS (DELETE FROM t RETURNING x) SELECT x FROM a"
    }

    fn one() -> String {
        "WITH a AS (DELETE FROM t RETURNING x) SELECT x FROM a"
    }

    fn read() -> Vec<String> {
        "SELECT x FROM t"
    }
}

struct Look(common::Peer);

impl Look {
    fn end(count: u8, rows: &[u8]) -> Vec<u8> {
        let done = [b"SELECT ".as_slice(), &[b'0' + count, 0]].concat();
        let done = common::Peer::frame(b'C', &done);
        [wire::BOUND, rows, &done].concat()
    }

    #[dope_fiber::fiber]
    async fn list(&mut self, db: pg::Database<Pick>) -> Result<Vec<String>, pg::Error> {
        self.0.answers(Pick::list().run(db).into_owned()).await
    }
}

#[dope_fiber::service]
impl Look {
    async fn serve(&mut self, db: pg::Database<Pick>) {
        use crate::common::wire::{ERROR, OK, ROW, UNDO};
        use dope::timer::Span;
        use pg::value::Cause;
        use std::mem::replace;
        const LONG: usize = 131_000;
        let long = [
            b"D\0\x01\xff\xc2\0\x01\0\x01\xff\xb8".as_slice(),
            &[b'y'; LONG],
        ]
        .concat();
        let null = Err(pg::Error::Value {
            column: 1,
            cause: Cause::Null,
        });
        self.0.step(LIST, &Self::end(1, ROW));
        self.0.step(wire::SYNC, wire::IDLE);
        assert_eq!(self.list(db).await.expect("one"), ["x"]);
        let many = [&ROW.repeat(7), &long, ROW].concat();
        self.0.step(LIST, &Self::end(9, &many));
        self.0.step(wire::SYNC, wire::IDLE);
        let rows = self.list(db).await.expect("nine");
        assert!(rows.len() == 9 && rows[7].len() == LONG && rows[8] == "x");

        for (rows, count) in [(NULL, 1), (&[ROW, &long, NULL].concat(), 3)] {
            self.0.step(LIST, &Self::end(count, rows));
            self.0.step(UNDO, UNDONE);
            assert_eq!(self.list(db).await, null);
        }
        self.0.step(ONE, &Self::end(0, b""));
        self.0.step(UNDO, UNDONE);
        let none = self.0.answers(Pick::one().run(db).into_owned()).await;
        assert_eq!(none, Err(pg::Error::Missing));

        let wide = [
            b"D\0\x20\0\x0a\0\x01\0\x20\0\0".as_slice(),
            &vec![b'y'; 2 << 20],
        ]
        .concat();
        let chunk = replace(&mut self.0.chunk, usize::MAX);
        self.0.step(LIST, &Self::end(9, &wide.repeat(9)));
        self.0.step(UNDO, UNDONE);
        let long = self.list(db).await;
        self.0.chunk = chunk;
        assert_eq!(long, Err(pg::Error::Long));
        self.0.step(READ, OK);
        let read = self.0.answers(Pick::read().run(db).into_owned()).await;
        assert_eq!(read.expect("behind what was too long"), ["x"]);
        assert_eq!(self.0.dials(), 1);

        let refused = [wire::BOUND, ROW, ERROR].concat();
        self.0.step(LIST, &refused);
        self.0.step(wire::SYNC, wire::IDLE);
        let refused = self.list(db).await;
        assert!(matches!(refused, Err(pg::Error::Database(report)) if report.code() == "22012"));
        self.0.step(LIST, &Self::end(1, ROW));
        self.0.step(wire::SYNC, &[ERROR, wire::IDLE].concat());
        let late = self.list(db).await;
        assert!(matches!(late, Err(pg::Error::Database(report)) if report.code() == "22012"));

        self.0.step(LIST, wire::BOUND);
        let gone = Pick::list().run(db).into_owned().timeout(Span::ms(20));
        let gone = self.0.answers(gone).await;
        assert!(matches!(gone, Err(pg::Error::Late(_))));
        let rest = Self::end(1, ROW);
        self.0.step(b"", &rest[wire::BOUND.len()..]);
        self.0.step(UNDO, UNDONE);
        self.0.step(READ, OK);
        let read = self.0.answers(Pick::read().run(db).into_owned()).await;
        assert_eq!(read.expect("behind what is undone"), ["x"]);

        self.0.step(READ, OK);
        self.0.step(LIST, &Self::end(1, ROW));
        self.0.step(wire::SYNC, wire::IDLE);
        self.0.step(READ, OK);
        let read = || Pick::read().run(db).into_owned();
        let list = Pick::list().run(db).into_owned();
        let all = (read(), list, read()).join();
        let (a, b, c) = self.0.answers(all).await;
        for answer in [a, b, c] {
            assert_eq!(answer.expect("answer"), ["x"]);
        }

        self.0.step(LIST, &Self::end(1, ROW)[..20]);
        self.0.eof = true;
        let lost = self.list(db).await;
        assert!(lost.is_err_and(|error| error.is_unavailable()));
    }
}

fn look(chunk: usize) {
    use crate::common::{
        Play,
        wire::{HELLO, READY, TEXT},
    };
    let mut peer = common::Peer::new(chunk);
    peer.step(HELLO, READY);
    let told = [&TEXT.repeat(3), wire::IDLE].concat();
    peer.parse(&PARSE.concat(), &told);
    Play(1).run(Look(peer));
}

#[test]
fn whole() {
    look(usize::MAX);
}

#[test]
fn pieces() {
    look(977);
}
