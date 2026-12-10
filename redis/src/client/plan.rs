use cartel_core::queue;
use dope::core::driver::settings::errors;
use dope::manifold::service::health;
use o3::alloc;

#[derive(Debug)]
pub enum Error {
    Allocation(alloc::Error),
    Queue(queue::Mismatch),
    Retry(health::Error),
    Connector(errors::Claim),
}

impl From<alloc::Error> for Error {
    fn from(err: alloc::Error) -> Self {
        Self::Allocation(err)
    }
}
