/// what SQLite was asked to do
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    Open,
    Prepare,
    Bind,
    Step,
}

/// what SQLite says of a failure, with its extended code
#[derive(Debug)]
pub struct Report {
    pub code: i32,
    pub action: Action,
    pub message: Box<str>,
}
