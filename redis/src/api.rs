//! Storage-preserving operations issued by one Redis runtime session.

use crate::{
    client,
    port::command::Command,
    request::{self, encode},
    value::{self, reply},
};
use cartel_core::frame::Sensitivity;
use client::ops::scripts;
use dope::core::driver::schedule::clock::timer;
use o3::{
    buffer::pool,
    mem::{Lease, Return, lease},
};
use std::num::NonZero;

pub struct Acquired<'d, F> {
    pub(crate) frame: F,
    pub(crate) deadline: timer::Alarm<'d, true>,
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8>
    Acquired<'d, Lease<client::Redis<'app, 's, 'd, B, ID>, lease::Open>>
{
    pub fn command<R, const N: usize>(
        self,
        args: &[&[u8]; N],
    ) -> Command<
        'app,
        's,
        'd,
        client::Redis<'app, 's, 'd, B, ID>,
        Result<R, reply::Failure<crate::Error<'d, ID>, value::Bytes<'app, 'd>>>,
        ID,
    > {
        let (client, frame) = self.frame.into_parts();
        let frame = encode::Encoder::new(frame).command(args);
        Command::new(client, frame, self.deadline)
    }

    pub fn set_ttl<R>(
        self,
        key: &[u8],
        value: &[u8],
        unit: &[u8],
        ttl: NonZero<u64>,
    ) -> Command<
        'app,
        's,
        'd,
        client::Redis<'app, 's, 'd, B, ID>,
        Result<R, reply::Failure<crate::Error<'d, ID>, value::Bytes<'app, 'd>>>,
        ID,
    > {
        let (client, frame) = self.frame.into_parts();
        let frame = encode::Encoder::new(frame).set_ttl(key, value, unit, ttl.get());
        Command::new(client, frame, self.deadline)
    }

    pub fn eval<R>(
        self,
        call: &impl scripts::Invocation,
    ) -> Command<
        'app,
        's,
        'd,
        client::Redis<'app, 's, 'd, B, ID>,
        Result<R, reply::Failure<crate::Error<'d, ID>, value::Bytes<'app, 'd>>>,
        ID,
    > {
        let (source, keys, args) = (call.script(), call.keys(), call.arguments());
        let length = match encode::Length::eval(source, keys, args) {
            Ok(length) => length,
            Err(error) => {
                let (client, frame) = self.frame.into_parts();
                client.return_item(frame);
                return Command::rejected(client, error);
            }
        };
        self.eval_sized(scripts::Prepared {
            source,
            keys,
            args,
            length,
        })
    }

    pub fn eval_sized<O>(
        self,
        call: scripts::Prepared<'_, impl AsRef<[u8]>, impl request::Bulk>,
    ) -> Command<'app, 's, 'd, client::Redis<'app, 's, 'd, B, ID>, O, ID> {
        let scripts::Prepared {
            source,
            keys,
            args,
            length,
        } = call;
        let (client, frame) = self.frame.into_parts();
        let out = match pool::Limit::try_from(frame, length.get(), Sensitivity::Plain) {
            Ok(out) => out,
            Err((frame, _, error)) => {
                client.return_item(frame);
                return Command::rejected(client, request::Error::Capacity(error));
            }
        };
        Command::new(
            client,
            encode::Writer::new(out).eval(source, keys, args),
            self.deadline,
        )
    }
}
