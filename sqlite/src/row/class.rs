use crate::row;

#[repr(u8)]
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Class {
    Integer,
    Number,
    Text,
    Blob,
}

impl Class {
    pub(crate) const fn is_match(self, actual: row::Kind) -> bool {
        match self {
            Self::Integer => matches!(actual, row::Kind::Integer),
            Self::Number => matches!(actual, row::Kind::Integer | row::Kind::Real),
            Self::Text => matches!(actual, row::Kind::Text),
            Self::Blob => matches!(actual, row::Kind::Blob),
        }
    }
}
