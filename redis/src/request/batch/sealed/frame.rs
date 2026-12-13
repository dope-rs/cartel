use core::fmt::NumBuffer;

use crate::{
    Buffer,
    port::Pools,
    request::{
        self,
        batch::{Fields, Meter, Payload, sensitivity},
        encode::{self, Checked, Exact, Length, Writer},
    },
};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::{
    pool,
    write::{
        Init as _,
        measured::{Bound, Fixed, Literal, Plan, Source},
    },
};

type Output = Result<NonEmpty<Buffer>, request::Error>;

pub struct Frame<'p, 'a, P: Payload> {
    grant: pool::Limit<&'p pool::Pool, ()>,
    ready: P::Ready<'a>,
}

pub struct Exec;

impl Literal for Exec {
    const BYTES: &'static [u8] = encode::EXEC;
}

pub(in crate::request) fn slices<const SECRET: bool, const N: usize>(
    span: pool::Span,
    prefix: &[&[u8]; N],
    tail: &[&[u8]],
) -> Output {
    let mut digits = NumBuffer::new();
    let (_, count) = Length::array(encode::add_count(N, tail.len())?, &mut digits)?;
    let fields = (Fields::new(prefix.as_slice()), Fields::new(tail));
    direct(span, SECRET, ((b"*", (count, b"\r\n")), fields))
}

fn direct(mut span: pool::Span, secret: bool, source: impl Source) -> Output {
    span.try_init(Plan::try_new(source)?)
        .map_err(request::Error::Capacity)?;
    encode::publish(Buffer::new(span, sensitivity(secret).policy()))
}

pub trait Path<P: Payload> {
    type And<O>;
    type Meter: Meter;
    type Bound<'p, 'a>;
    fn meter(base: Length) -> Self::Meter;
    fn direct(span: pool::Span, meter: Self::Meter, ready: P::Ready<'_>) -> Output;
    fn bind<'p, 'a>(
        program: P,
        scratch: &'a mut P::Scratch,
        pools: &'p Pools,
    ) -> Result<Self::Bound<'p, 'a>, request::Error>;
    fn acquire(batch: Self::Bound<'_, '_>) -> Option<Output>;
}

impl<P: Payload> Path<P> for Checked {
    type And<O> = Checked;
    type Meter = Length;
    type Bound<'p, 'a> = Frame<'p, 'a, P>;

    fn meter(base: Length) -> Length {
        base
    }

    fn direct(span: pool::Span, length: Length, ready: P::Ready<'_>) -> Output {
        let mut writer = Writer::try_new(span, length)?;
        let result = P::write(&mut writer, ready);
        writer.finish(sensitivity(P::SECRET), result)
    }

    fn bind<'p, 'a>(
        program: P,
        scratch: &'a mut P::Scratch,
        pools: &'p Pools,
    ) -> Result<Self::Bound<'p, 'a>, request::Error> {
        let mut length = Length::known::<{ (*encode::EXEC).len() }>();
        let ready = program.prepare(&mut length, scratch)?;
        Ok(Frame {
            grant: pools.bind(length)?,
            ready,
        })
    }

    fn acquire(batch: Self::Bound<'_, '_>) -> Option<Output> {
        let mut writer = Writer::new(batch.grant.acquire()?);
        let result = P::write(&mut writer, batch.ready).and_then(|()| writer.extend(encode::EXEC));
        Some(writer.finish(sensitivity(P::SECRET), result))
    }
}

impl<P: Payload> Path<P> for Exact
where
    for<'a> P::Ready<'a>: Source,
{
    type And<O> = O;
    type Meter = Exact;
    type Bound<'p, 'a> = Bound<'p, (P::Ready<'a>, Fixed<Exec>)>;

    fn meter(_: Length) -> Exact {
        Exact
    }

    fn direct(span: pool::Span, _: Exact, ready: P::Ready<'_>) -> Output {
        direct(span, P::SECRET, ready)
    }

    fn bind<'p, 'a>(
        program: P,
        scratch: &'a mut P::Scratch,
        pools: &'p Pools,
    ) -> Result<Self::Bound<'p, 'a>, request::Error> {
        let ready = program.prepare(&mut Exact, scratch)?;
        pools.bind_plan(Plan::try_new((ready, Fixed::<Exec>::VALUE))?)
    }

    fn acquire(batch: Self::Bound<'_, '_>) -> Option<Output> {
        let span = batch.acquire()?;
        Some(encode::publish(Buffer::new(
            span,
            sensitivity(P::SECRET).policy(),
        )))
    }
}
