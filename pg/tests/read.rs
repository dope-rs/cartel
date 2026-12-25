//! what is read out of bytes that are broken somewhere: values, texts of times, rows and answers

use pg::{row, sql, value};
use std::fmt;

pub mod common;

fn show<T: value::Value + fmt::Debug>(bytes: &[u8]) -> String {
    match T::item(bytes.into()).and_then(T::own) {
        Ok(value) => format!("{value:?}"),
        Err(cause) => cause.to_string(),
    }
}

fn parse<T: std::str::FromStr<Err: fmt::Display> + fmt::Debug>(text: &str) -> String {
    match text.parse::<T>() {
        Ok(value) => format!("{value:?}"),
        Err(cause) => cause.to_string(),
    }
}

/// a text for a type that is written so, bytes in hex for the others
fn read(kind: &str, text: &str) -> String {
    let digits = text.replace(' ', "").into_bytes();
    let bytes = || {
        let pairs = digits.as_chunks::<2>().0.iter();
        let bytes = pairs.map(|pair| {
            let pair = str::from_utf8(pair).expect("letters");
            u8::from_str_radix(pair, 16).expect("hex")
        });
        bytes.collect::<Vec<_>>()
    };
    match kind {
        "bool" => show::<bool>(&bytes()),
        "i32" => show::<i32>(&bytes()),
        "String" => show::<String>(&bytes()),
        "Range<i64>" => {
            use pg::Range;
            show::<Range<i64>>(&bytes())
        }
        "Vec<i32>" => show::<Vec<i32>>(&bytes()),
        "Vec<bool>" => show::<Vec<bool>>(&bytes()),
        "Jsonb" => {
            use pg::Jsonb;
            match <Jsonb<String> as value::Value>::item((&bytes()).into()) {
                Ok(json) => json.into_inner().to_owned(),
                Err(cause) => cause.to_string(),
            }
        }
        "Strings" => {
            use o3::data::bytes::json::Strings;
            match <Strings<Vec<u8>> as value::Value>::item((&bytes()).into()) {
                Ok(_) => "strings".into(),
                Err(cause) => cause.to_string(),
            }
        }
        "Date" => {
            use pg::Date;
            parse::<Date>(text)
        }
        "Time" => {
            use pg::Time;
            parse::<Time>(text)
        }
        "Timestamp" => {
            use pg::Timestamp;
            parse::<Timestamp>(text)
        }
        "Timestamptz" => parse::<pg::Timestamptz>(text),
        "Uuid" => {
            use pg::Uuid;
            parse::<Uuid>(text)
        }
        _ => panic!("no type of this table: {kind}"),
    }
}

#[test]
fn values() {
    let wrong = include_str!("broken.txt").lines().filter_map(|line| {
        let mut parts = line.splitn(3, " | ");
        let [kind, text, want] = [(); 3].map(|()| parts.next().expect("three parts"));
        let got = read(kind, text);
        (got != want).then(|| format!("{kind} | {text} | {got}"))
    });
    let wrong = wrong.collect::<Vec<_>>();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// the clock of the system in whole microseconds, as far as it goes
#[test]
fn system() -> Result<(), value::Invalid> {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    const UNIX: i64 = -946_684_800_000_000;
    const FIRST: i64 = -211_813_488_000_000_000;
    const LAST: i64 = 9_223_371_331_199_999_999;
    let base = UNIX_EPOCH - Duration::from_secs(2);
    for (nanos, us) in [(-1, -1), (-1_000_000_001, -1_000_001), (999, 0), (1000, 1)] {
        let at = base + Duration::from_nanos((2_000_000_000 + nanos) as u64);
        let value = pg::Timestamptz::try_from(at)?;
        assert_eq!(value, pg::Timestamptz(UNIX + us));
        let rest = Duration::from_nanos((nanos - us * 1000) as u64);
        assert_eq!(SystemTime::try_from(value)?, at - rest);
    }
    for us in [i64::MIN, i64::MAX, FIRST - 1, LAST + 1] {
        assert!(SystemTime::try_from(pg::Timestamptz(us)).is_err());
    }
    for us in [FIRST, LAST] {
        let at = SystemTime::try_from(pg::Timestamptz(us))?;
        assert_eq!(pg::Timestamptz::try_from(at)?, pg::Timestamptz(us));
    }
    let far = UNIX_EPOCH - Duration::from_secs(211_000_000_000);
    assert!(pg::Timestamptz::try_from(far).is_err());
    Ok(())
}

/// what does not go to the server at all
#[test]
fn refused() {
    use o3::data::bytes::write::Window;
    use pg::value::{Even, Param, Refused};
    let mut room = [0; 8];
    let mut out = Window::new(&mut room);
    assert_eq!("a\0".write(&mut out), Err(Refused::Nul(1)));
    let lack = Refused::Room { need: 12, spare: 8 };
    assert_eq!(5_i64.write(&mut out), Err(lack));
    // one list of several that go to one table has as many as the first
    let (wanted, found) = (3, 2);
    let short = Even(&[1, 2][..], wanted).write(&mut out);
    assert_eq!(short, Err(Refused::Uneven { wanted, found }));
}

/// how many rows an answer may have
#[test]
fn answers() -> Result<(), pg::Error> {
    use pg::{
        Answer,
        sql::{Count, Done, Own},
    };
    let row = b"D\0\0\0\x0c\0\x01\0\0\0\x02ok";
    let two = row.repeat(2);
    type First = Own<sql::First<String>>;
    assert_eq!(First::view(0, b"")?, None);
    assert_eq!(First::view(1, row)?, Some("ok".into()));
    assert_eq!(First::view(2, &two), Err(pg::Error::Many));
    type One = Own<sql::One<String>>;
    assert_eq!(One::view(0, b""), Err(pg::Error::Missing));
    assert_eq!(One::view(1, row)?, "ok");
    assert_eq!(One::view(2, &two), Err(pg::Error::Many));
    assert_eq!(Own::<sql::All<String>>::view(2, &two)?, ["ok", "ok"]);
    assert_eq!(Done::<true>::view(0, b""), Err(pg::Error::Missing));
    assert_eq!(Done::<false>::view(0, b""), Ok(()));
    assert_eq!(Count::view(3, b""), Ok(3));
    let three = [&row[..], b"D\0\0\0\x0a\0\x01\xff\xff\xff\xff", row].concat();
    let mut rows = rows::<String>(3, &three);
    assert_eq!(rows.next(), Some(Ok("ok")));
    assert!(rows.next().is_some_and(|row| row.is_err()));
    assert_eq!((rows.next(), rows.next()), (Some(Ok("ok")), None));
    assert!(pg::Rows::<(i64, (String, bool))>::is_same::<(
        i64,
        String,
        bool
    )>());
    assert!(!pg::Rows::<(i64, bool)>::is_same::<(i64, Option<bool>)>());
    assert!(!pg::Rows::<Vec<Option<i32>>>::is_same::<Vec<i32>>());
    Ok(())
}

fn rows<T: row::Read>(count: u64, data: &[u8]) -> pg::Rows<'_, T> {
    use pg::Answer as _;
    sql::All::<T>::view(count, data).expect("counted by the lane")
}

type Wide = (
    i32,
    String,
    Option<String>,
    (i32, bool),
    String,
    Option<i64>,
);

fn wide(text: &str, other: Option<&str>) -> Vec<u8> {
    let mut body = Vec::new();
    let last = 9i64.to_be_bytes();
    for column in [
        Some(b"\x80\0\0\x01".as_slice()),
        Some(text.as_bytes()),
        other.map(str::as_bytes),
        Some(b"\0\0\0\x05"),
        Some(b"\x01"),
        Some(text.as_bytes()),
        other.map(|_text| last.as_slice()),
    ] {
        let size = column.map_or(-1, |bytes| bytes.len() as i32);
        body.extend(size.to_be_bytes());
        body.extend(column.unwrap_or_default());
    }
    body
}

/// seven columns and what lies behind them
fn seven(body: &[u8], behind: &[u8]) -> Vec<u8> {
    use crate::common::Peer;
    let row = Peer::frame(b'D', &[&[0, 7], body].concat());
    [&row, behind].concat()
}

/// the same row read by hand, one column behind the other
fn judge(body: &[u8]) -> Result<(), (usize, value::Cause)> {
    const SIZES: [Option<usize>; 7] = [Some(4), None, None, Some(4), Some(1), None, Some(8)];
    let mut rest = body;
    let mut columns = Vec::new();
    for column in 1..=7 {
        let short = (column, value::Cause::Short);
        let Some((size, tail)) = rest.split_first_chunk() else {
            return Err(short);
        };
        let size = i32::from_be_bytes(*size);
        let count = if size == -1 { 0 } else { size as usize };
        let Some((bytes, tail)) = tail.split_at_checked(count) else {
            return Err(short);
        };
        columns.push((size != -1).then_some(bytes));
        rest = tail;
    }
    for (at, (bytes, size)) in columns.into_iter().zip(SIZES).enumerate() {
        let cause = match (bytes, size) {
            (None, _) if matches!(at, 2 | 6) => continue,
            (None, _) => value::Cause::Null,
            (Some(bytes), Some(size)) if bytes.len() != size => value::Cause::Size(bytes.len()),
            (Some([flag]), Some(1)) if *flag > 1 => value::Cause::Bool(*flag),
            (Some(_), Some(_)) => continue,
            (Some(bytes), None) => match str::from_utf8(bytes) {
                Ok(_) => continue,
                Err(error) => value::Cause::Text(error.valid_up_to()),
            },
        };
        return Err((at + 1, cause));
    }
    if rest.is_empty() {
        Ok(())
    } else {
        Err((8, value::Cause::Left))
    }
}

/// whatever stands in the row, and wherever it is cut
#[test]
fn every() {
    let letters =
        "a plain text, longer than any window that looks at it: 64 bytes and é behind them";
    let same = |body: &[u8], behind: &[u8]| {
        let data = seven(body, behind);
        let seen = rows::<Wide>(1, &data).next().expect("one row").map(drop);
        let told = judge(body).map_err(|(column, cause)| pg::Error::Value { column, cause });
        assert_eq!(seen, told, "{body:?} {}", behind.len());
    };
    let next = seven(&wide("the row behind", None), b"");
    for size in (0..=letters.len()).filter(|at| letters.is_char_boundary(*at)) {
        for other in [None, Some(""), Some(&letters[..size]), Some("短い")] {
            let body = wide(&letters[..size], other);
            for behind in [&[][..], b"C", &next] {
                let data = seven(&body, behind);
                let text = &letters[..size];
                let row = (i32::MIN + 1, text, other, (5, true), text, other.map(|_| 9));
                assert_eq!(rows::<Wide>(1, &data).next(), Some(Ok(row)));
                same(&[&body[..], b"x"].concat(), behind);
                if size % 7 != 0 {
                    continue;
                }
                for cut in 0..body.len() {
                    same(&body[..cut], behind);
                    for byte in [0, 0xff, body[cut] ^ 1, body[cut].wrapping_add(1)] {
                        let mut odd = body.clone();
                        odd[cut] = byte;
                        same(&odd, behind);
                    }
                }
            }
        }
    }
}

#[derive(pg::Table)]
#[table("seven")]
struct Seven {
    id: i32,
    name: String,
    note: Option<String>,
    count: i32,
    flag: bool,
    text: String,
    big: Option<i64>,
}

fn written(rows: pg::Rows<'_, Seven>) -> Result<String, pg::Error> {
    use o3::data::bytes::write::{Record as _, Records, Scribe as _};
    let mut out = String::new();
    let mut walk = rows.walk();
    while let Some(row) = <pg::Rows<'_, Seven> as Records>::next(&mut walk) {
        let row = row?;
        let (id, name, note, count, flag, text, big) = (&row).fields();
        let Ok(()) = out.put((*name, "|"));
        if let Some(note) = note {
            let Ok(()) = out.put((*note, "|"));
        }
        let Ok(()) = out.put((*text, "|"));
        out += &format!("{id} {count} {flag} {big:?}\n");
    }
    Ok(out)
}

#[test]
fn lent() {
    let read = |data: &[u8]| -> Result<String, pg::Error> {
        let mut out = String::new();
        for row in rows::<Seven>(2, data) {
            let row = row?;
            out += &format!("{}|", row.name);
            if let Some(note) = row.note {
                out += &format!("{note}|");
            }
            out += &format!(
                "{}|{} {} {} {:?}\n",
                row.text, row.id, row.count, row.flag, row.big
            );
        }
        Ok(out)
    };
    let letters =
        "a plain text, and é, longer than two windows that look at it: 80 bytes 短い, and on";
    let next = seven(&wide("the row behind", Some("é")), b"");
    for size in (0..=letters.len()).filter(|at| letters.is_char_boundary(*at)) {
        for other in [None, Some(""), Some(&letters[..size])] {
            let body = wide(&letters[..size], other);
            let whole = seven(&body, &next);
            assert_eq!(written(rows::<Seven>(2, &whole)), read(&whole));
            assert!(read(&whole).is_ok());
            if size % 5 != 0 {
                continue;
            }
            for cut in 0..body.len() {
                for byte in [0, 0x80, 0xff, body[cut] ^ 1] {
                    let mut odd = body.clone();
                    odd[cut] = byte;
                    let data = seven(&odd, &next);
                    assert_eq!(written(rows::<Seven>(2, &data)), read(&data), "{odd:?}");
                }
                let data = seven(&body[..cut], &next);
                assert_eq!(written(rows::<Seven>(2, &data)), read(&data));
            }
        }
    }
}
