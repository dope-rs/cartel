use std::{fmt, ops};

/// all that does not fit the database, told at once when the program starts
#[derive(Debug, Eq, PartialEq)]
pub struct Refusals(Box<[crate::Refusal]>);

impl From<Vec<crate::Refusal>> for Refusals {
    fn from(list: Vec<crate::Refusal>) -> Self {
        Self(list.into())
    }
}

impl ops::Deref for Refusals {
    type Target = [crate::Refusal];

    fn deref(&self) -> &[crate::Refusal] {
        &self.0
    }
}

impl fmt::Display for Refusals {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self.0.len();
        let places = if count == 1 { "place" } else { "places" };
        write!(
            f,
            "the program does not fit its database in {count} {places}"
        )?;
        self.0.iter().try_for_each(|one| write!(f, "\n{one}"))
    }
}
