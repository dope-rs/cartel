use crate::protocol::{
    encode::{EXECUTE, Error, SYNC, Writer, put, wire_length},
    messages,
    value::encode::{bind, sealed::Sealed as _},
};
use crate::schema::{Bind, TypedQuery};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::{
    self, pool,
    write::{self, Sink as _, SpareExt as _, consume, edit::Edit},
};
use std::borrow::Borrow;

pub(crate) fn owned<'p, Q: TypedQuery, P: Borrow<Q::Params<'p>>, const CLOSE: bool>(
    mut span: pool::Span,
    params: P,
) -> Result<NonEmpty<pool::Span>, crate::Error> {
    write::<Q, P, CLOSE, 1>(&mut span, [params])?;
    NonEmpty::try_new(span).map_err(|rejected| crate::Error::RequestLoad(rejected.discard()))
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

pub(crate) fn unnamed(out: &mut Writer<'_>) -> Result<(), Error> {
    const WIRE: &[u8] = &const {
        match build::<{ size("", &[1], &[1]) }>("", 0, &[1], &[1]) {
            Ok(wire) => wire,
            Err(_) => panic!("bind"),
        }
    };
    out.write_slice(&WIRE[..WIRE.len() - SYNC.len()])
}

pub(crate) fn write<
    'p,
    Q: TypedQuery,
    P: Borrow<Q::Params<'p>>,
    const CLOSE: bool,
    const N: usize,
>(
    span: &mut pool::Span,
    params: [P; N],
) -> Result<(), Error> {
    let wire = Q::BIND.wire::<true>();
    if Q::N_PARAMS == 0 {
        let record = &wire[..wire.len() - SYNC.len()];
        let trailer = if CLOSE { SYNC.as_slice() } else { &[] };
        // SAFETY: this span exclusively owns its unpublished suffix.
        let spare = unsafe { buffer::raw::Target::spare(span) };
        let total = record.len().saturating_mul(N).saturating_add(trailer.len());
        let size = consume::Error::check(total, spare.len());
        let count = if size.is_ok() {
            N
        } else {
            N.min(
                spare.len() / record.len()
                    + usize::from(spare.len() % record.len() >= Bind::<Q>::VALUES),
            )
        };
        for param in params.into_iter().take(count) {
            let _ = bind::<Q>(param.borrow());
        }
        size.map_err(Error::capacity)?;
        let (records, end) = spare[..total].split_at_mut(total - trailer.len());
        for dest in records.chunks_exact_mut(record.len()) {
            dest.write_copy_of_slice(record);
        }
        end.write_copy_of_slice(trailer);
        // SAFETY: all N records and the selected trailer now occupy this entire prefix.
        unsafe { buffer::raw::Target::complete(span, total) };
        return Ok(());
    }
    let mut out = Writer(write::SpareExt::spare(span));
    let result = (|| {
        for param in params {
            let start = Bind::<Q>::VALUES;
            let end = wire.len() - EXECUTE.len() - SYNC.len();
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
    })();
    write::Commit::commit(out.0);
    result
}
