use crate::common::postgres::startup;
use cartel_pg::api::results::group::Position;

pub const SCOPES: [(&[u8], bool, Position); 3] = [
    (
        b"SERROR\0VFATAL\0C57P01\0Mconnection\0\0",
        false,
        Position::Connection,
    ),
    (b"SFEHLER\0CXX000\0Mlocalized\0\0", false, Position::Unknown),
    (
        b"SFEHLER\0CXX000\0Mlocalized\0\0",
        true,
        Position::Command(0),
    ),
];

const CATALOG_WIRE: &[u8] = b"1\0\0\0\x04t\0\0\0\x06\0\0\
    T\0\0\0\x2c\0\x02\
    \0\0\0\0\0\0\0\0\0\0\x14\xff\xff\xff\xff\xff\xff\0\0\
    \0\0\0\0\0\0\0\0\0\0\x19\xff\xff\xff\xff\xff\xff\0\0\
    1\0\0\0\x04t\0\0\0\x06\0\0T\0\0\0\x65\0\x05\
    \0\0\0\0\0\0\0\0\0\0\x14\xff\xff\xff\xff\xff\xff\0\0\
    \0\0\0\0\0\0\0\0\0\0\x17\xff\xff\xff\xff\xff\xff\0\0\
    \0\0\0\0\0\0\0\0\0\0\x10\xff\xff\xff\xff\xff\xff\0\0\
    \0\0\0\0\0\0\0\0\0\x0e\xda\xff\xff\xff\xff\xff\xff\0\0\
    \0\0\0\0\0\0\0\0\0\0\x14\xff\xff\xff\xff\xff\xff\0\0\
    1\0\0\0\x04t\0\0\0\x06\0\0T\0\0\0\x19\0\x01\
    \0\0\0\0\0\0\0\0\0\x03\xf1\xff\xff\xff\xff\xff\xff\0\0\
    1\0\0\0\x04t\0\0\0\x06\0\0T\0\0\0\x19\0\x01\
    \0\0\0\0\0\0\0\0\0\x03\xf1\xff\xff\xff\xff\xff\xff\0\0\
    Z\0\0\0\x05I";

pub const CATALOG: [&[u8]; 13] = {
    let mut frames = [b"".as_slice(); 13];
    let mut rest = CATALOG_WIRE;
    let mut index = 0;
    while index < frames.len() {
        let [_, a, b, c, d] = rest.as_chunks::<5>().0[0];
        (frames[index], rest) = rest.split_at(1 + u32::from_be_bytes([a, b, c, d]) as usize);
        index += 1;
    }
    frames
};

pub(crate) const fn join<const N: usize>(first: &[u8], second: &[u8]) -> [u8; N] {
    let mut bytes = [0; N];
    let (left, right) = bytes.split_at_mut(first.len());
    left.copy_from_slice(first);
    right.copy_from_slice(second);
    bytes
}

pub const CATALOG_READY: &[u8] = &{
    const TEXT: usize = CATALOG[0].len() + CATALOG[1].len() + CATALOG[2].len();
    join::<{ TEXT + CATALOG_WIRE.len() }>(CATALOG_WIRE.split_at(TEXT).0, CATALOG_WIRE)
};

pub(crate) const fn scalar(oid: u32) -> [u8; 26] {
    let mut row = CATALOG[8].as_chunks::<26>().0[0];
    let (field, _) = row.split_at_mut(5 + 2 + 1 + 4 + 2).1.split_at_mut(4);
    field.copy_from_slice(&oid.to_be_bytes());
    row
}

pub const ROWS_COMPLETED: &[u8] = b"2\0\0\0\x04\
    D\0\0\0\x1b\0\x02\0\0\0\x08\0\0\0\0\0\0\0\x03\0\0\0\x05first\
    C\0\0\0\x0dSELECT 1\0\
    2\0\0\0\x04\
    D\0\0\0\x1c\0\x02\0\0\0\x08\0\0\0\0\0\0\0\x07\0\0\0\x06second\
    C\0\0\0\x0dSELECT 1\0\
    A\0\0\0\x17\0\0\0\x01group\0complete\0";
pub const NEXT_ROW: &[u8] = b"2\0\0\0\x04\
    D\0\0\0\x1b\0\x02\0\0\0\x08\0\0\0\0\0\0\0\x0b\0\0\0\x05third\
    C\0\0\0\x0dSELECT 1\0Z\0\0\0\x05I";

pub const MIXED_ROW_AND_NOTIFY: &[u8] = b"2\0\0\0\x04D\0\0\0\x32\0\x05\
    \0\0\0\x08\0\0\0\0\0\0\0\x07\0\0\0\x04\0\0\0\0\
    \0\0\0\x01\x01\0\0\0\x03\x01[]\0\0\0\x08\0\0\0\0\0\0\0\0\
    C\0\0\0\x0dSELECT 1\0Z\0\0\0\x05IA\0\0\0\x0c\0\0\0\x01a\0f\0";
pub const DUPLICATE: &[u8] = b"E\0\0\0\x25SERROR\0VERROR\0C23505\0Mduplicate\0\0";
pub const COMMAND_ERROR: &[u8] = DUPLICATE.split_at(5).1;
pub const DUPLICATE_IDLE: &[u8] = &join::<44>(DUPLICATE, startup::IDLE);
pub const DUPLICATE_AND_NOTIFY: &[u8] = &join::<57>(DUPLICATE_IDLE, b"A\0\0\0\x0c\0\0\0\x01a\0f\0");
