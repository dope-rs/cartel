use std::{error, fmt};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Invalid(pub &'static str);

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid input syntax for type ")?;
        f.write_str(self.0)
    }
}

impl error::Error for Invalid {}
