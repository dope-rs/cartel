pub const HELLO: &[u8] = b"\0\0\0\x34\0\x03\0\0user\0bob\0database\0bob\0client_encoding\0UTF8\0\0";
pub const READY: &[u8] = b"R\0\0\0\x08\0\0\0\0K\0\0\0\x0c12345678Z\0\0\0\x05I";
pub const CANCEL: &[u8] = b"\0\0\0\x10\x04\xd2\x16\x2e12345678";
pub const CANCELED: &[u8] = b"E\0\0\0\x0fC57014\0Mx\0\0";

pub const LOCK: &[u8] = b"P\0\0\0\x42\0SELECT pg_catalog.set_config('lock_timeout', '1000', true)\0\0\0B\0\0\0\x0c\0\0\0\0\0\0\0\0E\0\0\0\x09\0\0\0\0\0";
pub const LOCKED: &[u8] =
    b"1\0\0\0\x042\0\0\0\x04D\0\0\0\x0c\0\x01\0\0\0\x021sC\0\0\0\x0dSELECT 1\0";
pub const PARSE: [&[u8]; 6] = [
    b"P\0\0\0\x20Item.read\0SELECT x FROM t\0\0\0D\0\0\0\x0fSItem.read\0",
    b"P\0\0\0\x1fItem.one\0SELECT x FROM t\0\0\0D\0\0\0\x0eSItem.one\0",
    b"P\0\0\0\x1dItem.put\0DELETE FROM t\0\0\0D\0\0\0\x0eSItem.put\0",
    b"P\0\0\0\x20Item.flow\0SELECT x FROM t\0\0\0D\0\0\0\x0fSItem.flow\0",
    b"P\0\0\0\x1eItem.long\0SELECT $1\0\0\x01\0\0\0\x19D\0\0\0\x0fSItem.long\0",
    SYNC,
];
pub const TEXT: &[u8] = b"1\0\0\0\x04t\0\0\0\x06\0\0T\0\0\0\x1a\0\x01x\0\0\0\0\0\0\0\0\0\0\x19\xff\xff\xff\xff\xff\xff\0\0";
pub const PARSED: [&[u8]; 6] = [
    TEXT,
    TEXT,
    b"1\0\0\0\x04t\0\0\0\x06\0\0n\0\0\0\x04",
    TEXT,
    b"1\0\0\0\x04t\0\0\0\x0a\0\x01\0\0\0\x19T\0\0\0\x1a\0\x01x\0\0\0\0\0\0\0\0\0\0\x19\xff\xff\xff\xff\xff\xff\0\0",
    IDLE,
];

pub const READ: &[u8] = b"B\0\0\0\x19\0Item.read\0\0\x01\0\x01\0\0\0\x01\0\0E\0\0\0\x09\0\0\0\0\0";
pub const ONE: &[u8] = b"B\0\0\0\x18\0Item.one\0\0\x01\0\x01\0\0\0\x01\0\0E\0\0\0\x09\0\0\0\0\0";
pub const PUT: &[u8] =
    b"B\0\0\0\x16\0Item.put\0\0\x01\0\x01\0\0\0\0E\0\0\0\x09\0\0\0\0\0S\0\0\0\x04";
pub const FLOW: &[u8] =
    b"B\0\0\0\x19\0Item.flow\0\0\x01\0\x01\0\0\0\x01\0\0E\0\0\0\x09\0\0\0\0\0S\0\0\0\x04";
pub const SYNC: &[u8] = b"S\0\0\0\x04";

pub const BOUND: &[u8] = b"2\0\0\0\x04";
pub const ROW: &[u8] = b"D\0\0\0\x0b\0\x01\0\0\0\x01x";
pub const DONE: &[u8] = b"C\0\0\0\x0dSELECT 1\0";
pub const GONE: &[u8] = b"C\0\0\0\x0dDELETE 1\0";
pub const ERROR: &[u8] = b"E\0\0\0\x0fC22012\0Mx\0\0";
pub const IDLE: &[u8] = b"Z\0\0\0\x05I";
pub const OK: &[u8] = b"2\0\0\0\x04D\0\0\0\x0b\0\x01\0\0\0\x01xC\0\0\0\x0dSELECT 1\0Z\0\0\0\x05I";
pub const KEPT: &[u8] = b"2\0\0\0\x04C\0\0\0\x0dDELETE 1\0Z\0\0\0\x05I";

pub const BEGIN: &[u8] = b"Q\0\0\0\x0aBEGIN\0";
pub const OPEN: &[u8] = b"C\0\0\0\x0aBEGIN\0Z\0\0\0\x05T";
pub const TX: &[u8] = b"Z\0\0\0\x05T";
pub const FAILED: &[u8] = b"Z\0\0\0\x05E";
pub const UNDO: &[u8] = b"Q\0\0\0\x0dROLLBACK\0";
pub const BACK: &[u8] = b"C\0\0\0\x0dROLLBACK\0Z\0\0\0\x05I";
