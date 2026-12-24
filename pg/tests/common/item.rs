use crate::common::wire;

#[derive(pg::Table)]
#[table("t")]
pub struct Item {
    pub x: String,
}

#[pg::queries(most = 200_000)]
impl Item {
    pub fn read() -> Vec<String> {
        "SELECT x FROM t"
    }

    pub fn one() -> String {
        "SELECT x FROM t"
    }

    pub fn put() -> u64 {
        "DELETE FROM t"
    }

    pub fn flow() -> Stream<String> {
        "SELECT x FROM t"
    }

    pub fn long(x: &str) -> Vec<String> {
        "SELECT $1"
    }
}

impl Item {
    /// the bytes of so many `read()` in one go
    pub fn reads(count: usize) -> Vec<u8> {
        use crate::common::wire::READ;
        [&READ.repeat(count), wire::SYNC].concat()
    }

    /// the bytes of `long(text)`
    pub fn longs(text: &str) -> Vec<u8> {
        use crate::common::Peer;
        let size = text.len() as u32;
        let body = [
            b"\0Item.long\0\0\x01\0\x01\0\x01".as_slice(),
            &size.to_be_bytes(),
            text.as_bytes(),
            b"\0\x01\0\0",
        ];
        let bind = Peer::frame(b'B', &body.concat());
        [&bind, b"E\0\0\0\x09\0\0\0\0\0".as_slice(), wire::SYNC].concat()
    }

    /// a row of one letter
    pub fn row(text: u8) -> Vec<u8> {
        use crate::common::wire::ROW;
        [&ROW[..11], &[text]].concat()
    }

    /// the answer to one `read()` of several
    pub fn part(text: u8) -> Vec<u8> {
        use crate::common::wire::{BOUND, DONE};
        [BOUND, &Self::row(text), DONE].concat()
    }
}
