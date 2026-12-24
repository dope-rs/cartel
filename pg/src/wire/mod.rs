use crate::{config, value};
use o3::data::bytes::{
    text,
    write::{self, Scribe as _},
};

mod simple;
pub(crate) use simple::{Point, Simple};

pub(crate) const LONG: &str = "a message of the server is longer than `WINDOW`";

pub(crate) fn head(bytes: &[u8]) -> Result<Option<(u8, usize)>, crate::Error> {
    let [tag, a, b, c, d, ..] = bytes else {
        return Ok(None);
    };
    let len = i32::from_be_bytes([*a, *b, *c, *d]);
    if len < 4 {
        return Err(crate::Error::Broken("invalid message length"));
    }
    Ok(Some((*tag, len as usize + 1)))
}

pub(crate) fn count(tag: &[u8]) -> Result<u64, crate::Error> {
    let mut words = tag.rsplitn(2, |&c| c == b' ');
    match (words.next(), words.next()) {
        (Some([b'A'..=b'Z', ..]), _) => Ok(0),
        (Some(last), Some(_)) => {
            use o3::proof::decimal::{Entire, Liberal, Parsing, Signless};
            Parsing::<u64, Signless, Liberal, Entire>::parse(last)
                .or(Err(crate::Error::Broken("invalid command count")))
        }
        _ => Err(crate::Error::Broken("invalid command tag")),
    }
}

pub(crate) fn is_open(body: &[u8]) -> Result<bool, crate::Error> {
    match body {
        b"I" => Ok(false),
        b"T" | b"E" => Ok(true),
        _ => Err(crate::Error::Broken("invalid ReadyForQuery status")),
    }
}

pub(crate) fn field<'l>(bytes: &mut &'l [u8]) -> Result<&'l [u8], crate::Error> {
    use o3::data::bytes::scan::Hit;
    let (text, _, tail) = Hit::find(bytes, &[0])
        .map_err(|_dry| crate::Error::Broken("unterminated string"))?
        .parts();
    *bytes = tail;
    Ok(text)
}

pub(crate) fn part(mut body: &[u8], tag: u8) -> &[u8] {
    while let Some((&at, rest)) = body.split_first() {
        body = rest;
        match field(&mut body) {
            Ok(text) if at == tag => return text,
            Ok(_) => {}
            Err(_) => break,
        }
    }
    b""
}

pub(crate) fn state(code: &[u8]) -> Result<&[u8], crate::Error> {
    if code.len() == 5 {
        Ok(code)
    } else {
        Err(crate::Error::Broken("missing or invalid SQLSTATE"))
    }
}

/// the server closes behind it: `V` says so, or `S` from one before 9.6
pub(crate) fn is_last(body: &[u8]) -> bool {
    b"VS"
        .iter()
        .any(|&tag| matches!(part(body, tag), b"FATAL" | b"PANIC"))
}

pub(crate) const SYNC: &[u8; 5] = b"S\0\0\0\x04";
pub(crate) const FLUSH: &[u8; 5] = b"H\0\0\0\x04";
pub(crate) const EXECUTE: &[u8; 10] = b"E\0\0\0\x09\0\0\0\0\0";
pub(crate) const TLS: &[u8; 8] = b"\0\0\0\x08\x04\xd2\x16\x2f";

pub(crate) fn length(need: usize) -> Result<[u8; 4], value::Refused> {
    match i32::try_from(need) {
        Ok(len) => Ok(len.to_be_bytes()),
        Err(_) => Err(value::Refused::Room {
            need,
            spare: i32::MAX as usize,
        }),
    }
}

/// `bytes` behind their length
pub(crate) fn sized(out: &mut write::Window<'_>, bytes: &[u8]) -> Result<(), value::Refused> {
    Ok(out.put((length(bytes.len())?, bytes))?)
}

pub(crate) fn cancel([a, b, c, d, w, x, y, z]: [u8; 8]) -> [u8; 16] {
    [0, 0, 0, 16, 4, 210, 22, 46, a, b, c, d, w, x, y, z]
}

pub(crate) fn named<'a>(tag: &'a [u8; 1], name: &'a str) -> impl write::Phrase + 'a {
    let size = (6 + name.len() as i32).to_be_bytes();
    (tag, (size, (b"S", (name, b"\0"))))
}

fn stated<'a>(key: &'a [u8], value: &'a Option<text::Clean<String>>) -> [&'a [u8]; 3] {
    match value {
        Some(value) => [key, value.view().bytes(), b"\0"],
        None => [b"", b"", b""],
    }
}

pub(crate) fn startup(
    login: &config::Address,
    out: &mut write::Window<'_>,
) -> Result<(), value::Refused> {
    const USER: &[u8] = b"\0\x03\0\0user\0";
    const DB: &[u8] = b"\0database\0";
    const SET: &[u8] = b"\0client_encoding\0UTF8\0";
    let user = login.user.view().bytes();
    let db = match &login.database {
        Some(name) => name.view().bytes(),
        None => user,
    };
    let [name, label, end] = stated(b"application_name\0", &login.name);
    let [key, path, stop] = stated(b"search_path\0", &login.schema);
    let parts = [USER, user, DB, db, SET, name, label, end, key, path, stop];
    let mut size = 5;
    for part in parts {
        size += part.len();
    }
    Ok(out.put((length(size)?, (parts, b"\0")))?)
}
