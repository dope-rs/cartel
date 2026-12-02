use crate::{
    client::{self, Command, ReplyError, ops::scripts},
    request::{self, encode, encode::write::script},
};
use cartel_core::frame::Sensitivity;
use dope::core::driver::schedule::clock::timer;
use o3::{
    buffer::pool,
    mem::{Lease, Return, lease},
};
use std::num::NonZero;

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> client::Redis<'app, 's, 'd, B, ID> {
    pub fn command<R, const N: usize>(
        self,
        args: &[&[u8]; N],
    ) -> Command<'app, 's, 'd, Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(self, out.command(args), self.port.deadline)
    }

    pub fn slices<'a, R, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        tail: impl AsRef<[&'a [u8]]>,
    ) -> Command<'app, 's, 'd, Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(self, out.slices(prefix, tail), self.port.deadline)
    }

    pub fn secret<'a, R, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        tail: impl AsRef<[&'a [u8]]>,
    ) -> Command<'app, 's, 'd, Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(self, out.secret(prefix, tail), self.port.deadline)
    }

    pub fn items<R, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        declared: usize,
        items: impl Iterator<Item = impl AsRef<[u8]>> + Clone,
    ) -> Command<'app, 's, 'd, Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        let items = items.map(|item| [item]);
        Command::new(
            self,
            out.sequence(prefix, declared, items),
            self.port.deadline,
        )
    }

    pub fn pairs<R, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        declared: usize,
        items: impl Iterator<Item = (impl AsRef<[u8]>, impl AsRef<[u8]>)> + Clone,
    ) -> Command<'app, 's, 'd, Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            out.sequence(prefix, declared, items),
            self.port.deadline,
        )
    }

    pub fn range<R, const N: usize>(
        self,
        verb: &[u8],
        suffix: &[&[u8]; N],
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Command<'app, 's, 'd, Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            out.range(verb, suffix, key, start, stop),
            self.port.deadline,
        )
    }

    pub fn scan<R, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        cursor: u64,
        pattern: Option<&[u8]>,
        count: Option<NonZero<u64>>,
    ) -> Command<'app, 's, 'd, Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            out.scan(prefix, cursor, pattern, count),
            self.port.deadline,
        )
    }

    pub fn float<R, const EXISTS: bool>(
        self,
        verb: &[u8],
        key: &[u8],
        value: f64,
        member: &[u8],
    ) -> Command<'app, 's, 'd, Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            out.float::<EXISTS>(verb, key, value, member),
            self.port.deadline,
        )
    }

    pub fn set_ttl<R>(
        self,
        key: &[u8],
        value: &[u8],
        unit: &[u8],
        ttl: NonZero<u64>,
    ) -> Command<'app, 's, 'd, Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            out.set_ttl(key, value, unit, ttl.get()),
            self.port.deadline,
        )
    }

    pub fn eval<R>(
        self,
        source: &[u8],
        keys: &[impl AsRef<[u8]>],
        args: &[impl request::Bulk],
    ) -> Command<'app, 's, 'd, Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        let length = match script::length(source, keys, args) {
            Ok(length) => length,
            Err(error) => return Command::rejected(self, error),
        };
        self.eval_prepared(scripts::Prepared {
            source,
            keys,
            args,
            length,
        })
    }

    pub fn eval_prepared<O>(
        self,
        call: scripts::Prepared<'_, impl AsRef<[u8]>, impl request::Bulk>,
    ) -> Command<'app, 's, 'd, Self, O, ID> {
        let scripts::Prepared {
            source,
            keys,
            args,
            length,
        } = call;
        let out = match self.port.requests.sized(length) {
            Ok(out) => out,
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(
            self,
            script::eval(encode::Writer::new(out), source, keys, args),
            self.port.deadline,
        )
    }

    pub fn eval_call<R>(
        self,
        call: &impl scripts::Invocation,
    ) -> Command<'app, 's, 'd, Self, Result<R, ReplyError<'app, 'd, ID>>, ID> {
        self.eval(call.script(), call.keys(), call.arguments())
    }
}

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
        Result<R, ReplyError<'app, 'd, ID>>,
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
        Result<R, ReplyError<'app, 'd, ID>>,
        ID,
    > {
        let (client, frame) = self.frame.into_parts();
        let frame = encode::Encoder::new(frame).set_ttl(key, value, unit, ttl.get());
        Command::new(client, frame, self.deadline)
    }

    pub fn eval<R>(
        self,
        source: &[u8],
        keys: &[impl AsRef<[u8]>],
        args: &[impl request::Bulk],
    ) -> Command<
        'app,
        's,
        'd,
        client::Redis<'app, 's, 'd, B, ID>,
        Result<R, ReplyError<'app, 'd, ID>>,
        ID,
    > {
        let length = match script::length(source, keys, args) {
            Ok(length) => length,
            Err(error) => {
                let (client, frame) = self.frame.into_parts();
                client.return_item(frame);
                return Command::rejected(client, error);
            }
        };
        self.eval_prepared(scripts::Prepared {
            source,
            keys,
            args,
            length,
        })
    }

    pub fn eval_prepared<O>(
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
            script::eval(encode::Writer::new(out), source, keys, args),
            self.deadline,
        )
    }
}
