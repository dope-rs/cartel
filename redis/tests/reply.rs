//! what is read out of a reply, by the type that a query declares, and where it is broken

use redis::wire;
use std::fmt;

pub mod common;

type Reply<T> = redis::Command<(), T>;

#[derive(redis::Shape, Debug, PartialEq)]
struct Pair(String, i64);

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(flat)]
struct Row {
    key: String,
    num: i64,
}

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(flat)]
struct Entry(Vec<i64>, String);

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(map)]
struct Map {
    name: String,
    id: Option<i64>,
}

#[derive(redis::Shape, Debug, PartialEq)]
#[shape(lines)]
struct Lines {
    n: u64,
    url: Option<String>,
}

#[derive(redis::Shape, Debug, PartialEq)]
enum Kind {
    #[shape(integer)]
    Done(i64),
    #[shape(tag = "1")]
    Full { n: u64 },
    #[shape(tag = 1)]
    Miss(String),
    #[shape(tag = "bye")]
    End,
}

/// its items one behind the other, as they lie
struct Items(String);

impl fmt::Debug for Items {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl redis::Shape for Items {
    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, redis::Error> {
        let mut all = Vec::new();
        while !reply.is_done() {
            use redis::wire::Item;
            all.push(match reply.next()? {
                Item::Text(text) => format!("+{}", text.escape_ascii()),
                Item::Big(text) => format!("({}", text.escape_ascii()),
                Item::Error(text) => format!("-{}", text.escape_ascii()),
                Item::Double(n, text) => format!("{n:?},{}", text.escape_ascii()),
                item => format!("{item:?}"),
            });
        }
        Ok(Self(all.join(" ")))
    }
}

fn show<T: redis::Shape + fmt::Debug>(bytes: &[u8]) -> String {
    match Reply::<T>::read(bytes) {
        Ok(value) => format!("{value:?}"),
        Err(error) => error.to_string(),
    }
}

fn read(kind: &str, bytes: &[u8]) -> String {
    use redis::Report;
    use std::num::NonZeroU64;
    match kind {
        "items" => show::<Items>(bytes),
        "()" => show::<()>(bytes),
        "bool" => show::<bool>(bytes),
        "i64" => show::<i64>(bytes),
        "u64" => show::<u64>(bytes),
        "f64" => show::<f64>(bytes),
        "count" => show::<Option<NonZeroU64>>(bytes),
        "String" => show::<String>(bytes),
        "bytes" => show::<Vec<u8>>(bytes),
        "Option<String>" => show::<Option<String>>(bytes),
        "Result<u64>" => show::<Result<u64, Report>>(bytes),
        "Vec<Result<u64>>" => show::<Vec<Result<u64, Report>>>(bytes),
        "Vec<i64>" => show::<Vec<i64>>(bytes),
        "Vec<Option<bool>>" => show::<Vec<Option<bool>>>(bytes),
        "Vec<(String,f64)>" => show::<Vec<(String, f64)>>(bytes),
        "Vec<[u64;2]>" => show::<Vec<[u64; 2]>>(bytes),
        "Vec<[i64;0]>" => show::<Vec<[i64; 0]>>(bytes),
        "[i64;2]" => show::<[i64; 2]>(bytes),
        "[i64;0]" => show::<[i64; 0]>(bytes),
        "(u64,bool,String)" => show::<(u64, bool, String)>(bytes),
        "(u64,Vec<Option<(f64,f64)>>)" => show::<(u64, Vec<Option<(f64, f64)>>)>(bytes),
        "Pair" => show::<Pair>(bytes),
        "Vec<Row>" => show::<Vec<Row>>(bytes),
        "Vec<Entry>" => show::<Vec<Entry>>(bytes),
        "Map" => show::<Map>(bytes),
        "Lines" => show::<Lines>(bytes),
        "Kind" => show::<Kind>(bytes),
        _ => panic!("no type of this table: {kind}"),
    }
}

/// the bytes of a text with `\r`, `\n`, `\0`, and `\f` for 255, in it
fn bytes(text: &str) -> Vec<u8> {
    let mut all = Vec::new();
    let mut letters = text.bytes();
    while let Some(byte) = letters.next() {
        all.push(match byte {
            b'\\' => match letters.next().expect("a letter") {
                b'r' => b'\r',
                b'n' => b'\n',
                b'f' => 0xff,
                _ => 0,
            },
            byte => byte,
        });
    }
    all
}

/// a line for each reply: the type, its bytes with `\r\n`, `\0` and `\f` for 255, and what is read
#[test]
fn types() {
    let wrong = include_str!("reply.txt").lines().filter_map(|line| {
        let mut parts = line.splitn(3, " | ");
        let [kind, text, want] = [(); 3].map(|()| parts.next().expect("three parts"));
        let got = read(kind, &bytes(text));
        (got != want).then(|| format!("{kind} | {text} | {got}"))
    });
    let wrong = wrong.collect::<Vec<_>>();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
