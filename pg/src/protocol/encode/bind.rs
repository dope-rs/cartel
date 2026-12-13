use crate::port::requests::Buffer;
use crate::protocol::{
    encode::{Capacity, EXECUTE, Error, SYNC, Writer, put, wire_length},
    messages,
    value::encode::{Parameters, Values, bind, sealed::Sealed},
};
use crate::schema::{self, TypedQuery};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::{
    pool::{self, pattern},
    write::{self, Sink as _},
};
use std::{borrow::Borrow, marker::PhantomData};

type Fields<'p, Q> = Values<<<Q as TypedQuery>::Params<'p> as Parameters<Q>>::Values<'p>>;

struct Bind<Q, const CLOSE: bool>(PhantomData<Q>);

impl<Q: TypedQuery, const CLOSE: bool> pattern::Template for Bind<Q, CLOSE> {
    const PREFIX: &'static [u8] = &[messages::Fe::BIND];
    const BEFORE: &'static [u8] = Q::BIND
        .wire::<false>()
        .split_at(schema::Bind::<Q>::VALUES)
        .0
        .split_at(5)
        .1;
    const AFTER: &'static [u8] = {
        let tail = Q::BIND
            .wire::<false>()
            .split_at(schema::Bind::<Q>::VALUES)
            .1;
        tail.split_at(tail.len() - EXECUTE.len()).0
    };
    const SUFFIX: &'static [u8] = EXECUTE;
    const TRAILER: &'static [u8] = if CLOSE { SYNC } else { &[] };
}

pub(crate) fn owned<'p, Q: TypedQuery, I, const CLOSE: bool, const N: usize>(
    slot: Buffer<I>,
    params: [impl Borrow<Q::Params<'p>>; N],
) -> Result<NonEmpty<pool::Span>, crate::Error>
where
    Capacity<I>: pattern::Bound,
{
    let span = if Q::PARAM_OIDS.is_empty() {
        let mut span = slot.into_span();
        fixed::<Q, CLOSE, N>(&mut span, params)?;
        span
    } else {
        let result = slot
            .0
            .try_write::<Bind<Q, CLOSE>, Fields<'p, Q>, _, N>(params, |param, fields| {
                bind::<Q>(param.borrow()).fill::<Q>(fields.narrow())
            });
        match result {
            Ok(span) => span,
            Err((mut span, params)) => {
                let mut out = Writer::new(write::SpareExt::spare(&mut span));
                let result = write::<Q, CLOSE, N>(&mut out, params);
                write::Commit::commit(out.0);
                result?;
                span
            }
        }
    };
    NonEmpty::try_new(span).map_err(Into::into)
}

fn fixed<'p, Q: TypedQuery, const CLOSE: bool, const N: usize>(
    span: &mut pool::Span,
    params: [impl Borrow<Q::Params<'p>>; N],
) -> Result<(), Error> {
    let record = Q::BIND.wire::<false>();
    let batch = pool::Append::try_repeated(span, record, N - 1, Q::BIND.wire::<CLOSE>());
    let count = match &batch {
        Ok(_) => N,
        Err(error) => {
            let (_, room) = error.into_parts();
            N.min(
                room / record.len() + usize::from(room % record.len() >= schema::Bind::<Q>::VALUES),
            )
        }
    };
    for param in params.into_iter().take(count) {
        let _ = bind::<Q>(param.borrow());
    }
    batch.map_err(Error::capacity)?.commit();
    Ok(())
}

pub(crate) const fn size(name: &str, formats: &[u16], results: &[u16]) -> usize {
    28 + name.len() + 2 * (formats.len() + results.len())
}

pub(crate) const fn build<const N: usize>(
    name: &str,
    params: i16,
    formats: &[u16],
    results: &[u16],
) -> Result<[u8; N], Error> {
    let mut wire = [0; N];
    let mut tail = wire.as_mut_slice();
    const fn codes<'a>(mut tail: &'a mut [u8], mut values: &[u16]) -> &'a mut [u8] {
        tail = put(tail, &(values.len() as u16).to_be_bytes());
        while let Some((&code, rest)) = values.split_first() {
            tail = put(tail, &code.to_be_bytes());
            values = rest;
        }
        tail
    }
    let expected = size(name, formats, results);
    if expected != N {
        return Err(Error::PreparationSize {
            expected,
            actual: N,
        });
    }
    let length = match wire_length::<true>(N - 1 - EXECUTE.len() - SYNC.len()) {
        Ok(length) => length,
        Err(error) => return Err(error),
    };
    tail = put(tail, &[messages::Fe::BIND]);
    tail = put(tail, &length.to_be_bytes());
    tail = put(tail, &[0]);
    tail = put(tail, name.as_bytes());
    tail = put(tail, &[0]);
    tail = codes(tail, formats);
    tail = put(tail, &params.to_be_bytes());
    tail = codes(tail, results);
    tail = put(tail, EXECUTE);
    tail.copy_from_slice(SYNC);
    Ok(wire)
}

const UNNAMED: &[u8] = &const {
    match build::<{ size("", &[1], &[1]) }>("", 0, &[1], &[1]) {
        Ok(wire) => wire,
        Err(_) => panic!("bind"),
    }
};

pub(crate) const EXEC_UNNAMED: &[u8] = UNNAMED.split_at(UNNAMED.len() - SYNC.len()).0;

pub(crate) const BEGIN: &[u8; 46] = &command("BEGIN");
pub(crate) const COMMIT: &[u8; 47] = &command("COMMIT");
pub(crate) const ROLLBACK: &[u8; 49] = &command("ROLLBACK");

const fn command<const N: usize>(sql: &str) -> [u8; N] {
    let mut wire = [0; N];
    super::parse(&mut wire, "", sql, &[], (sql.len() + 8) as i32).copy_from_slice(UNNAMED);
    wire
}

fn write<'p, Q: TypedQuery, const CLOSE: bool, const N: usize>(
    out: &mut Writer<'_>,
    params: [impl Borrow<Q::Params<'p>>; N],
) -> Result<(), Error> {
    let wire = Q::BIND.wire::<false>();
    let start = schema::Bind::<Q>::VALUES;
    let end = wire.len() - EXECUTE.len();
    for param in params {
        out.write_byte(messages::Fe::BIND)?;
        let mut head = out.header()?;
        let mut values = Writer::new(head.spare());
        let result = (|| {
            values.write_slice(&wire[5..start])?;
            bind::<Q>(param.borrow()).write::<Q>(&mut values)?;
            values.write_slice(&wire[start..end])
        })();
        let (_, len) = values.complete::<4, _>(result)?;
        head.commit(len);
        out.write_slice(EXECUTE)?;
    }
    if CLOSE {
        out.sync()?;
    }
    Ok(())
}
