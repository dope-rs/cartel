use o3::proof::outcome;
use std::fmt;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Refused {
    Room { need: usize, spare: usize },
    Nul(usize),
    Uneven { wanted: usize, found: usize },
}

impl From<outcome::Dearth<usize, usize>> for Refused {
    fn from(short: outcome::Dearth<usize, usize>) -> Self {
        let outcome::Dearth { need, spare } = short;
        Self::Room { need, spare }
    }
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Room { need, spare } => {
                write!(f, "a question needs {need} bytes with {spare} available")
            }
            Self::Nul(at) => write!(f, "a text holds a NUL at byte {at}, PostgreSQL takes none"),
            Self::Uneven { wanted, found } => {
                write!(
                    f,
                    "unnest takes arrays of one length, not {wanted} and {found}"
                )
            }
        }
    }
}
