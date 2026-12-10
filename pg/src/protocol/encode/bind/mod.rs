use crate::port::{Instance, requests::Buffer};
use crate::protocol::{
    encode::{EXECUTE, Error, SYNC, Writer, put, wire_length},
    messages,
    value::encode::{Parameters, bind, sealed::Sealed},
};
use crate::schema::{Bind, TypedQuery};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::{
    pool,
    write::{self, Sink as _},
};
use std::borrow::Borrow;

mod sealed;

pub(crate) trait Minimum {
    const MIN: usize;
}

impl Minimum for () {
    const MIN: usize = 0;
}

impl<I: Instance> Minimum for I {
    const MIN: usize = I::MIN_REQUEST_BYTES;
}

pub(crate) fn owned<'p, Q: TypedQuery, I: Minimum, const CLOSE: bool, const N: usize>(
    slot: Buffer<I>,
    params: [impl Borrow<Q::Params<'p>>; N],
) -> Result<NonEmpty<pool::Span>, crate::Error> {
    let mut span = slot.into_span();
    if Q::PARAM_OIDS.is_empty() {
        sealed::fixed::<Q, _, CLOSE, N>(&mut span, params)?;
    } else if const { fits::<Q, Q::Params<'p>, I, CLOSE, N>() } {
        fill::<Q, I, CLOSE, N, true>(&mut span, params)?;
    } else {
        fill::<Q, I, CLOSE, N, false>(&mut span, params)?;
    }
    NonEmpty::try_new(span).map_err(Into::into)
}

const fn extent<Q: TypedQuery, A: Sealed, const CLOSE: bool, const N: usize>() -> usize {
    Q::BIND
        .wire::<false>()
        .len()
        .saturating_add(A::MAX_WIRE)
        .saturating_mul(N)
        .saturating_add(if CLOSE { SYNC.len() } else { 0 })
}

const fn fits<Q: TypedQuery, P: Parameters<Q>, I: Minimum, const CLOSE: bool, const N: usize>()
-> bool {
    extent::<Q, P::Values<'_>, CLOSE, N>() <= I::MIN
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
    let length = match wire_length(N - 1 - EXECUTE.len() - SYNC.len()) {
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

pub(crate) const UNNAMED_EXECUTE: &[u8] = UNNAMED.split_at(UNNAMED.len() - SYNC.len()).0;

pub(crate) const BEGIN: &[u8; 46] = &command("BEGIN");
pub(crate) const COMMIT: &[u8; 47] = &command("COMMIT");
pub(crate) const ROLLBACK: &[u8; 49] = &command("ROLLBACK");

const fn command<const N: usize>(sql: &str) -> [u8; N] {
    let mut wire = [0; N];
    super::parse(&mut wire, "", sql, &[], (sql.len() + 8) as i32).copy_from_slice(UNNAMED);
    wire
}

fn fill<'p, Q: TypedQuery, I: Minimum, const CLOSE: bool, const N: usize, const FITS: bool>(
    span: &mut pool::Span,
    params: [impl Borrow<Q::Params<'p>>; N],
) -> Result<(), Error> {
    let mut out = Writer::<FITS>(write::SpareExt::spare(span));
    let result = write::<Q, I, CLOSE, N, FITS>(&mut out, params);
    write::Commit::commit(out.0);
    result
}

fn write<'p, Q: TypedQuery, I: Minimum, const CLOSE: bool, const N: usize, const FITS: bool>(
    out: &mut Writer<'_, FITS>,
    params: [impl Borrow<Q::Params<'p>>; N],
) -> Result<(), Error> {
    let wire = Q::BIND.wire::<false>();
    let start = Bind::<Q>::VALUES;
    let end = wire.len() - EXECUTE.len();
    for param in params {
        out.write_byte(messages::Fe::BIND)?;
        let mut head = out.header()?;
        let mut values = Writer::<FITS>(head.spare());
        let result = (|| {
            values.write_slice(&wire[5..start])?;
            write_args::<Q, Q::Params<'p>, _, I, CLOSE, N, FITS>(
                bind::<Q>(param.borrow()),
                &mut values,
            )?;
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

fn write_args<
    Q: TypedQuery,
    P: Parameters<Q>,
    A: Sealed,
    I: Minimum,
    const CLOSE: bool,
    const N: usize,
    const FITS: bool,
>(
    args: A,
    out: &mut Writer<'_, FITS>,
) -> Result<(), Error> {
    const { assert!(!FITS || !fits::<Q, P, I, CLOSE, N>() || extent::<Q, A, CLOSE, N>() <= I::MIN) };
    args.write::<Q, FITS>(out)
}
