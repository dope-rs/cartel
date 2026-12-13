pub(crate) struct Fe;

impl Fe {
    pub(super) const PROTOCOL: u32 = 0x0003_0000;
    pub(crate) const CANCEL: u32 = 80877102;

    pub(super) const PARSE: u8 = b'P';
    pub(super) const BIND: u8 = b'B';
    pub(super) const EXECUTE: u8 = b'E';
    pub(super) const SYNC: u8 = b'S';
    pub(super) const PASSWORD: u8 = b'p';
}

pub(super) struct Be;

impl Be {
    pub(super) const AUTH: u8 = b'R';
    pub(super) const PARAM_STATUS: u8 = b'S';
    pub(super) const BACKEND_KEY: u8 = b'K';
    pub(super) const READY: u8 = b'Z';
    pub(super) const ROW_DESC: u8 = b'T';
    pub(super) const DATA_ROW: u8 = b'D';
    pub(super) const COMMAND_DONE: u8 = b'C';
    pub(super) const PARSE_DONE: u8 = b'1';
    pub(super) const BIND_DONE: u8 = b'2';
    pub(super) const ERROR: u8 = b'E';
    pub(super) const NOTICE: u8 = b'N';
    pub(super) const NOTIFY: u8 = b'A';
    pub(super) const NO_DATA: u8 = b'n';
    pub(super) const EMPTY_QUERY: u8 = b'I';
    pub(super) const PARAM_DESC: u8 = b't';
    pub(super) const SUSPENDED: u8 = b's';
}

pub(super) struct Auth;

impl Auth {
    pub(super) const OK: u32 = 0;
    pub(super) const SASL: u32 = 10;
    pub(super) const SASL_MORE: u32 = 11;
    pub(super) const SASL_FINAL: u32 = 12;
}
