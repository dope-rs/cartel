//! Storage-preserving operations issued by one Redis runtime session.

use crate::{client, port::command::Command, request, value::reply};
use client::ops::scripts::{self, Frame as _};
use dope::core::driver::schedule::clock::timer;
use o3::mem::{Lease, lease};

pub struct Acquired<'d, F> {
    pub(crate) frame: F,
    pub(crate) deadline: timer::Alarm<'d, true>,
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8>
    Acquired<'d, Lease<client::Redis<'app, 's, 'd, B, ID>, lease::Open>>
{
    pub fn eval<R>(
        self,
        call: &impl scripts::Invocation,
    ) -> Command<
        'app,
        's,
        'd,
        client::Redis<'app, 's, 'd, B, ID>,
        Result<R, reply::Failure<crate::Error<'d, ID>, crate::Bytes<'app, 'd>>>,
        ID,
    > {
        let client = *self.frame.sink();
        scripts::Prepared::issue(call, client, self.frame, self.deadline)
    }

    pub fn eval_sized<O>(
        self,
        call: scripts::Prepared<'_, impl AsRef<[u8]>, impl request::Bulk>,
    ) -> Command<'app, 's, 'd, client::Redis<'app, 's, 'd, B, ID>, O, ID> {
        let client = *self.frame.sink();
        let out = match self.frame.sized(call.length) {
            Ok(out) => out,
            Err(error) => return Command::rejected(client, error),
        };
        Command::new(client, call.write(out), self.deadline)
    }
}
