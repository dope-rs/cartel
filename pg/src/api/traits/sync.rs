use crate::{api, port::requests};
use cartel_core::reply::recv;

pub trait Sync {
    const BOUNDARY: requests::Boundary = requests::Boundary::Close;
    const ACCEPTED: recv::Accepted;
}

impl<T> Sync for api::ExtractAll<T> {
    const ACCEPTED: recv::Accepted = recv::Accepted::Complete;
}

impl<const REQUIRED: bool> Sync for api::ExtractUnit<REQUIRED> {
    const BOUNDARY: requests::Boundary = if REQUIRED {
        requests::Boundary::Required
    } else {
        requests::Boundary::Close
    };
    const ACCEPTED: recv::Accepted = recv::Accepted::Unit;
}

impl<T> Sync for api::ExtractFirst<T> {
    const ACCEPTED: recv::Accepted = recv::Accepted::First;
}
