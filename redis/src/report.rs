pub(crate) const NOSCRIPT: &str = "NOSCRIPT";
/// nothing was done, later it may be
pub(crate) const LATER: [&str; 4] = ["LOADING", "BUSY", "MASTERDOWN", "CLUSTERDOWN"];

pub(crate) fn code(text: &[u8]) -> &[u8] {
    let end = text.iter().position(|byte| *byte == b' ');
    &text[..end.unwrap_or(text.len())]
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report(Box<str>);

impl Report {
    pub(crate) fn new(text: &[u8]) -> Self {
        Self(String::from_utf8_lossy(text).into())
    }

    pub fn code(&self) -> &str {
        &self.0[..code(self.0.as_bytes()).len()]
    }

    pub fn message(&self) -> &str {
        &self.0
    }
}
