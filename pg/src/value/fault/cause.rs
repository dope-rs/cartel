use o3::data::bytes::json;
use std::fmt;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cause {
    Null,
    Size(usize),
    Text(usize),
    Json(json::Fault),
    Bool(u8),
    Range(i64),
    Flags(u8),
    Header(u32),
    Axes(i32),
    Type(u32),
    Short,
    Left,
    Columns(u16),
}

impl Cause {
    /// a number that its range does not hold
    pub(crate) fn away(n: impl Into<i64>) -> Self {
        Self::Range(n.into())
    }
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("unexpected NULL"),
            Self::Size(n) => write!(f, "invalid length {n}"),
            Self::Text(at) => write!(f, "invalid UTF-8 at byte {at}"),
            Self::Json(json::Fault { at, cause }) => match cause {
                json::Cause::Depth => f.write_str("excessive JSON depth"),
                _ => write!(f, "invalid JSONB at byte {at}"),
            },
            Self::Bool(n) => write!(f, "invalid boolean {n}"),
            Self::Range(n) => write!(f, "integer {n} does not fit the requested type"),
            Self::Flags(n) => write!(f, "invalid range flags {n}"),
            Self::Header(n) => write!(f, "invalid array flags {n}"),
            Self::Axes(n) => write!(f, "unsupported array dimension count {n}"),
            Self::Type(n) => {
                use crate::value::Kind;
                write!(f, "unexpected elements of {}", Kind(*n))
            }
            Self::Short => f.write_str("truncated data"),
            Self::Left => f.write_str("trailing data"),
            Self::Columns(n) => write!(f, "unexpected field count {n}"),
        }
    }
}
