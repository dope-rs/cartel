use std::io;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Reply(pg::Error),
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<pg::Error> for Error {
    fn from(error: pg::Error) -> Self {
        Self::Reply(error)
    }
}
