use std::fmt;

/// a statement that does not fit its database, and the reason
#[derive(Debug, Eq, PartialEq)]
pub struct Refusal {
    pub name: &'static str,
    pub sql: &'static str,
    pub why: Box<str>,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.name, self.why)?;
        if self.sql.is_empty() {
            return Ok(());
        }
        write!(f, "\n    {}", self.sql)
    }
}
