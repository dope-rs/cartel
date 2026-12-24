pub mod common;

use pg::{row, sql, value};

#[derive(Debug, PartialEq)]
struct Todo {
    id: i64,
    detail: String,
    done: bool,
}

#[derive(Clone, Copy)]
struct View<'l> {
    id: i64,
    detail: &'l str,
    done: bool,
}

impl row::Read for Todo {
    type Parts = (i64, String, bool);
    type Lent = Self::Parts;
    type View<'l> = View<'l>;
    type Own = Self;

    fn view((id, detail, done): <Self::Parts as row::Part>::View<'_>) -> View<'_> {
        View { id, detail, done }
    }

    fn own(view: View<'_>) -> Result<Self, value::Cause> {
        Ok(Self {
            id: view.id,
            detail: view.detail.into(),
            done: view.done,
        })
    }
}

impl sql::Project for Todo {
    type Fields = (i64, String, bool);
    type Row = Todo;
    fn project((id, detail, done): Self::Fields) -> Self {
        Todo { id, detail, done }
    }
}

fn rows<T: row::Read>(count: u64, data: &[u8]) -> pg::Rows<'_, T> {
    use pg::Answer as _;
    sql::All::<T>::view(count, data).expect("counted by the lane")
}

#[test]
fn model() -> Result<(), pg::Error> {
    use pg::{Answer as _, row::Read, sql::Select};
    type Pick = Select<Todo, (i64, String, bool)>;
    assert!(
        pg::Rows::<Todo>::is_same::<Pick>() && pg::Rows::<Todo>::is_same::<(i64, (String, bool))>()
    );
    assert!(!pg::Rows::<Todo>::is_same::<(i64, Option<String>, bool)>());
    assert!(!pg::Rows::<Pick>::is_same::<(i32, String, bool)>());
    assert!(!pg::Rows::<Pick>::is_same::<i64>());
    assert!(!pg::Rows::<Vec<Option<i32>>>::is_same::<Vec<i32>>());
    let data = b"D\0\0\0\x1d\0\x03\0\0\0\x08\0\0\0\0\0\0\0\x09\0\0\0\x02hi\0\0\0\x01\x01";
    let view = rows::<Todo>(1, data).next().ok_or(pg::Error::Missing)??;
    assert_eq!(view.detail.as_ptr(), data[23..].as_ptr());
    let mut owned = sql::All::<Pick>::own(rows(1, data))?;
    assert_eq!(Todo::own(view), Ok(owned.pop().ok_or(pg::Error::Missing)?));
    Ok(())
}

#[test]
fn middle() {
    let mut rows = rows::<(String, bool)>(3,
        b"D\0\0\0\x10\0\x02\0\0\0\x01a\0\0\0\x01\x01D\0\0\0\x10\0\x02\0\0\0\x01b\0\0\0\x01\x02D\0\0\0\x10\0\x02\0\0\0\x01c\0\0\0\x01\0");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows.next(), Some(Ok(("a", true))));
    assert_eq!(
        rows.next(),
        Some(Err(pg::Error::Value {
            column: 2,
            cause: value::Cause::Bool(2)
        }))
    );
    assert_eq!(rows.next(), Some(Ok(("c", false))));
    assert_eq!(rows.next(), None);
}

#[test]
fn frame() {
    for (data, count) in [(b"D\0\0\0\x06\0\0", 0), (b"D\0\0\0\x06\0\x02", 2)] {
        assert_eq!(
            rows::<i16>(1, data).next(),
            Some(Err(pg::Error::Value {
                column: if count == 0 { 1 } else { 2 },
                cause: value::Cause::Columns(count)
            }))
        );
    }
}

#[test]
fn body() {
    let short = b"D\0\0\0\x0b\0\x01\0\0\0\x02x";
    let extra = b"D\0\0\0\x0c\0\x01\0\0\0\x01xy";
    for (data, column, cause) in [
        (short.as_slice(), 1, value::Cause::Short),
        (extra.as_slice(), 2, value::Cause::Left),
        (b"D\0\0\0\x08\0\x01\0\0", 1, value::Cause::Short),
    ] {
        assert_eq!(
            rows::<String>(1, data).next(),
            Some(Err(pg::Error::Value { column, cause }))
        );
    }
}

#[test]
fn null() {
    let data = b"D\0\0\0\x0a\0\x01\xff\xff\xff\xff";
    assert_eq!(rows::<Option<i32>>(1, data).next(), Some(Ok(None)));
    assert_eq!(
        rows::<i32>(1, data).next(),
        Some(Err(pg::Error::Value {
            column: 1,
            cause: value::Cause::Null
        }))
    );
}

fn first<T: row::Read>(data: &[u8]) -> Option<pg::Error> {
    rows::<T>(1, data).next()?.err()
}

#[test]
fn column() {
    let data = b"D\0\0\0\x13\0\x03\0\0\0\x01a\xff\xff\xff\xff\0\0\0\0";
    let end = |cause, column| Some(pg::Error::Value { column, cause });
    let seen = first::<(String, Option<i32>, i32)>(data);
    assert_eq!(seen, end(value::Cause::Size(0), 3));
    let seen = first::<(String, i32, String)>(data);
    assert_eq!(seen, end(value::Cause::Null, 2));
    let seen = first::<(i32, Option<i32>, String)>(data);
    assert_eq!(seen, end(value::Cause::Size(1), 1));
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
