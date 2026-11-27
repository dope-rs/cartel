use crate::{
    client::{self, Command, ops::scripts},
    request::{self, encode, encode::write::script},
};
use cartel_core::{deadline, frame::Sensitivity};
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
    ) -> Command<'app, 's, 'd, Self, R, ID> {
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
    ) -> Command<'app, 's, 'd, Self, R, ID> {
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
    ) -> Command<'app, 's, 'd, Self, R, ID> {
        let out = match self.port.requests.frame() {
            Ok(frame) => encode::Encoder::new(frame),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(self, out.secret(prefix, tail), self.port.deadline)
    }

    pub fn items<R, I, K, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        declared: usize,
        items: I,
    ) -> Command<'app, 's, 'd, Self, R, ID>
    where
        I: Iterator<Item = K> + Clone,
        K: AsRef<[u8]>,
    {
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

    pub fn pairs<R, I, K, V, const N: usize>(
        self,
        prefix: &[&[u8]; N],
        declared: usize,
        items: I,
    ) -> Command<'app, 's, 'd, Self, R, ID>
    where
        I: Iterator<Item = (K, V)> + Clone,
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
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
    ) -> Command<'app, 's, 'd, Self, R, ID> {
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
    ) -> Command<'app, 's, 'd, Self, R, ID> {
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
    ) -> Command<'app, 's, 'd, Self, R, ID> {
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
    ) -> Command<'app, 's, 'd, Self, R, ID> {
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

    pub fn eval<R, K, A>(
        self,
        source: &[u8],
        keys: &[K],
        args: &[A],
    ) -> Command<'app, 's, 'd, Self, R, ID>
    where
        K: AsRef<[u8]>,
        A: request::Bulk,
    {
        let out = match script::length(source, keys, args) {
            Ok(length) => self.port.requests.sized(length),
            Err(error) => Err(error),
        };
        self.script(out, self.port.deadline, source, keys, args)
    }

    pub fn eval_prepared<R, K, A>(
        self,
        call: scripts::Prepared<'_, K, A>,
    ) -> Command<'app, 's, 'd, Self, R, ID>
    where
        K: AsRef<[u8]>,
        A: request::Bulk,
    {
        let scripts::Prepared {
            source,
            keys,
            args,
            length,
        } = call;
        self.script(
            self.port.requests.sized(length),
            self.port.deadline,
            source,
            keys,
            args,
        )
    }

    pub fn eval_call<R, I>(self, call: &I) -> Command<'app, 's, 'd, Self, R, ID>
    where
        I: scripts::Invocation,
    {
        self.eval(call.script(), call.keys(), call.arguments())
    }

    fn script<R, K, A>(
        self,
        out: Result<pool::Limit<pool::Span, Sensitivity>, request::Error>,
        clock: impl deadline::Start<'d>,
        source: &[u8],
        keys: &[K],
        args: &[A],
    ) -> Command<'app, 's, 'd, Self, R, ID>
    where
        K: AsRef<[u8]>,
        A: request::Bulk,
    {
        let out = match out {
            Ok(out) => encode::Writer::new(out),
            Err(error) => return Command::rejected(self, error),
        };
        Command::new(self, script::eval(out, source, keys, args), clock)
    }
}

pub struct Acquired<'d, C: Return<Item = pool::Span>> {
    pub(crate) frame: Lease<C, lease::Open>,
    pub(crate) deadline: timer::Alarm<'d, true>,
}

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8>
    Acquired<'d, client::Redis<'app, 's, 'd, B, ID>>
{
    pub fn command<R, const N: usize>(
        self,
        args: &[&[u8]; N],
    ) -> Command<'app, 's, 'd, client::Redis<'app, 's, 'd, B, ID>, R, ID> {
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
    ) -> Command<'app, 's, 'd, client::Redis<'app, 's, 'd, B, ID>, R, ID> {
        let (client, frame) = self.frame.into_parts();
        let frame = encode::Encoder::new(frame).set_ttl(key, value, unit, ttl.get());
        Command::new(client, frame, self.deadline)
    }

    pub fn eval<R, K, A>(
        self,
        source: &[u8],
        keys: &[K],
        args: &[A],
    ) -> Command<'app, 's, 'd, client::Redis<'app, 's, 'd, B, ID>, R, ID>
    where
        K: AsRef<[u8]>,
        A: request::Bulk,
    {
        let length = script::length(source, keys, args);
        let (client, out, clock) = self.into_sized_parts(length);
        client.script(out, clock, source, keys, args)
    }

    pub fn eval_prepared<R, K, A>(
        self,
        call: scripts::Prepared<'_, K, A>,
    ) -> Command<'app, 's, 'd, client::Redis<'app, 's, 'd, B, ID>, R, ID>
    where
        K: AsRef<[u8]>,
        A: request::Bulk,
    {
        let scripts::Prepared {
            source,
            keys,
            args,
            length,
        } = call;
        let (client, out, clock) = self.into_sized_parts(Ok(length));
        client.script(out, clock, source, keys, args)
    }

    fn into_sized_parts(
        self,
        length: Result<encode::Length, request::Error>,
    ) -> (
        client::Redis<'app, 's, 'd, B, ID>,
        Result<pool::Limit<pool::Span, Sensitivity>, request::Error>,
        timer::Alarm<'d, true>,
    ) {
        let (client, frame) = self.frame.into_parts();
        let out = match length {
            Err(error) => {
                client.return_item(frame);
                Err(error)
            }
            Ok(length) => match pool::Limit::try_from(frame, length.get(), Sensitivity::Plain) {
                Ok(out) => Ok(out),
                Err((frame, _, error)) => {
                    client.return_item(frame);
                    Err(request::Error::Capacity(error))
                }
            },
        };
        (client, out, self.deadline)
    }
}
