use crate::{api::Client, port::Instance};
use std::mem::ManuallyDrop;

mod target;
pub(crate) use target::Target;

pub struct Lease<'app, 'port: 'app, 'd: 'port, I, T, const ID: u8 = 0>
where
    I: Instance<Queries: 'd>,
    T: Target<'d, ID>,
{
    pub(in crate::api) client: Client<'app, 'port, 'd, I, ID, T>,
}

impl<'app, 'port, 'd, I, T, const ID: u8> Lease<'app, 'port, 'd, I, T, ID>
where
    I: Instance<Queries: 'd>,
    T: Target<'d, ID>,
{
    pub(in crate::api) fn settle(self) -> T {
        ManuallyDrop::new(self).client.target
    }
}

impl<'d, I, T, const ID: u8> Drop for Lease<'_, '_, 'd, I, T, ID>
where
    I: Instance<Queries: 'd>,
    T: Target<'d, ID>,
{
    fn drop(&mut self) {
        self.client
            .target
            .abort::<true>(self.client.port, crate::Error::Closed);
    }
}
