use crate::protocol::{
    encode::{EXECUTE, Error, SYNC, Writer, put, wire_length},
    messages,
    value::encode::{bind, sealed::Sealed as _},
};
use crate::schema::{Bind, TypedQuery};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::{
    pool,
    write::{self, Sink as _, SpareExt as _, edit::Edit},
};
use std::borrow::Borrow;

mod sealed;

pub(crate) fn owned<'p, Q: TypedQuery, const CLOSE: bool, const N: usize>(
    mut span: pool::Span,
    params: [impl Borrow<Q::Params<'p>>; N],
) -> Result<NonEmpty<pool::Span>, crate::Error> {
    if Q::N_PARAMS == 0 {
        sealed::fixed::<Q, _, CLOSE, N>(&mut span, params)?;
    } else {
        let mut out = Writer(write::SpareExt::spare(&mut span));
        let result = write::<Q, CLOSE, N>(&mut out, params);
        write::Commit::commit(out.0);
        result?;
    }
    NonEmpty::try_new(span).map_err(Into::into)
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

fn write<'p, Q: TypedQuery, const CLOSE: bool, const N: usize>(
    out: &mut Writer<'_>,
    params: [impl Borrow<Q::Params<'p>>; N],
) -> Result<(), Error> {
    let wire = Q::BIND.wire::<false>();
    let start = Bind::<Q>::VALUES;
    let end = wire.len() - EXECUTE.len();
    for param in params {
        out.write_byte(messages::Fe::BIND)?;
        let mut edit = Edit::try_new(out.0.spare(), &[0; 4]).map_err(Error::capacity)?;
        let (prefix, spare) = edit.parts();
        let mut values = Writer(spare);
        let result = (|| {
            values.write_slice(&wire[5..start])?;
            bind::<Q>(param.borrow()).write::<Q>(&mut values)?;
            values.write_slice(&wire[start..end])
        })();
        values.complete::<4, _>(prefix, result)?;
        edit.commit();
        out.write_slice(EXECUTE)?;
    }
    if CLOSE {
        out.sync()?;
    }
    Ok(())
}
