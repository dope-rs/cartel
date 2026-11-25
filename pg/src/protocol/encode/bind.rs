use super::{EXECUTE, Error, SYNC, Writer, put, wire_length};
use crate::{
    protocol::{
        messages,
        value::encode::{self as value, WriteArguments as _},
    },
    schema::{Admission, TypedQuery},
};
use o3::buffer::{
    pool,
    raw::Target,
    write::{Sink as _, SpareExt as _, consume, edit::Edit},
};
use std::marker::PhantomData;

/// The fixed bytes of a typed Bind, Execute and Sync.
pub struct Bind<Q: ?Sized> {
    wire: &'static [u8],
    query: PhantomData<fn(&Q) -> &Q>,
}

impl<Q: TypedQuery> Bind<Q> {
    const VALUES: usize = 11 + Q::STATEMENT_NAME.len() + 2 * Q::PARAM_FORMAT_CODES.len();

    pub const fn size() -> usize {
        size(
            Q::STATEMENT_NAME,
            Q::PARAM_FORMAT_CODES,
            Q::RESULT_FORMAT_CODES,
        )
    }

    pub const fn fixed<const N: usize>() -> Self {
        Self {
            wire: &const {
                match build::<N>(
                    Q::STATEMENT_NAME,
                    Q::N_PARAMS,
                    Q::PARAM_FORMAT_CODES,
                    Q::RESULT_FORMAT_CODES,
                ) {
                    Ok(wire) => wire,
                    Err(_) => panic!("bind"),
                }
            },
            query: PhantomData,
        }
    }
}

const fn size(name: &str, formats: &[u16], results: &[u16]) -> usize {
    28 + name.len() + 2 * (formats.len() + results.len())
}

const fn build<const N: usize>(
    name: &str,
    params: i16,
    formats: &[u16],
    results: &[u16],
) -> Result<[u8; N], Error> {
    let mut wire = [0; N];
    let mut tail = wire.as_mut_slice();
    const fn codes(tail: &mut &mut [u8], mut values: &[u16]) {
        put(tail, &(values.len() as u16).to_be_bytes());
        while let Some((&code, rest)) = values.split_first() {
            put(tail, &code.to_be_bytes());
            values = rest;
        }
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
    put(&mut tail, &[messages::Fe::BIND]);
    put(&mut tail, &length.to_be_bytes());
    put(&mut tail, &[0]);
    put(&mut tail, name.as_bytes());
    put(&mut tail, &[0]);
    codes(&mut tail, formats);
    put(&mut tail, &params.to_be_bytes());
    codes(&mut tail, results);
    put(&mut tail, EXECUTE);
    put(&mut tail, SYNC);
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

impl<Q: TypedQuery> Admission<Q> {
    pub(crate) fn write<
        'p,
        const CLOSE: bool,
        const N: usize,
        P: std::borrow::Borrow<Q::Params<'p>>,
    >(
        &self,
        span: &mut pool::Span,
        params: [P; N],
    ) -> Result<(), Error> {
        let wire = Q::BIND.wire;
        if Q::N_PARAMS == 0 {
            let record = &wire[..wire.len() - SYNC.len()];
            let trailer = if CLOSE { SYNC.as_slice() } else { &[] };
            // SAFETY: this span exclusively owns its unpublished suffix.
            let spare = unsafe { Target::spare(span) };
            let total = record.len().saturating_mul(N).saturating_add(trailer.len());
            let size = consume::Error::check(total, spare.len());
            // A custom projection can have effects. On a short frame, run only
            // members whose value position was reached, in declaration order.
            let count = if size.is_ok() {
                N
            } else {
                N.min(
                    spare.len() / record.len()
                        + usize::from(spare.len() % record.len() >= Bind::<Q>::VALUES),
                )
            };
            for param in params.into_iter().take(count) {
                let _ = value::bind::<Q>(param.borrow());
            }
            size.map_err(Error::capacity)?;
            let (records, end) = spare[..total].split_at_mut(total - trailer.len());
            for dest in records.chunks_exact_mut(record.len()) {
                dest.write_copy_of_slice(record);
            }
            end.write_copy_of_slice(trailer);
            // SAFETY: all N records and the selected trailer now occupy this entire prefix.
            unsafe { Target::complete(span, total) };
            return Ok(());
        }
        let mut out = Writer(o3::buffer::write::SpareExt::spare(span));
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
                    value::bind::<Q>(param.borrow()).write::<Q>(&mut values)?;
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
        out.0.commit();
        result
    }
}
