/// what the server does with one statement
#[derive(Clone, Debug, PartialEq)]
pub enum Act {
    Well,
    /// works at it so many milliseconds, or for ever
    Busy(Option<u64>),
    Refuse(&'static str),
    /// what it has prepared fits its tables no more
    Stale,
    /// the session ends, and a pooler does not know with what
    Last {
        is_pooler: bool,
    },
    /// it answers, and ends the session behind that
    Rest,
    /// the connection ends, so many bytes behind what is said by now
    Cut(usize),
    Hush,
    /// these bytes for an answer, and nothing behind them
    Say(Vec<u8>),
}
