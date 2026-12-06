use cartel_pg::api::results::group::Position;
pub const COMMAND_ERROR: &[u8] = b"SERROR\0VERROR\0C23505\0Mduplicate\0\0";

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

pub const CATALOG_READY: &[u8] = b"1\0\0\0\x04t\0\0\0\x06\0\0\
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
pub const DUPLICATE_AND_NOTIFY: &[u8] = b"E\0\0\0\x25SERROR\0VERROR\0C23505\0Mduplicate\0\0\
    Z\0\0\0\x05IA\0\0\0\x0c\0\0\0\x01a\0f\0";
