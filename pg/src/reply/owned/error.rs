use crate::reply::server;

pub enum Error {
    Driver(crate::Error),
    Decode(crate::Error),
    Server(server::Diagnostic),
}
