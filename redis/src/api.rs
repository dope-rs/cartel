//! Storage-preserving operations issued by one Redis runtime session.

use crate::client::ops::scripts;
use crate::{Response, client::Redis, request};
use dope::core::driver::schedule::clock::timer;
use o3::{
    buffer::pool,
    mem::{Lease, Return as _, lease},
};

pub struct Acquired<'d, F> {
    pub(crate) frame: F,
    pub(crate) deadline: timer::Alarm<'d, true>,
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8>
    Acquired<'d, Lease<Redis<'app, 's, 'd, B, ID>, lease::Open>>
{
    pub fn eval<R>(
        self,
        call: &scripts::Prepared<'_, impl scripts::Sequence, impl scripts::Sequence>,
    ) -> Response<'app, 's, 'd, Redis<'app, 's, 'd, B, ID>, R, ID> {
        let (client, span) = self.frame.into_parts();
        let frame =
            pool::Limit::try_from(span, call.length.get(), ()).map_err(|(span, (), cause)| {
                client.return_item(span);
                request::Error::Capacity(cause)
            });
        call.issue(client, frame, self.deadline)
    }
}
