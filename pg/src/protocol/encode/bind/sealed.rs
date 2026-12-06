use crate::{
    protocol::{encode::Error, value::encode::bind},
    schema::{Bind, TypedQuery},
};
use o3::buffer::{self, pool, write::consume};
use std::borrow::Borrow;

pub(super) fn fixed<
    'p,
    Q: TypedQuery,
    P: Borrow<Q::Params<'p>>,
    const CLOSE: bool,
    const N: usize,
>(
    span: &mut pool::Span,
    params: [P; N],
) -> Result<(), Error> {
    let record = Q::BIND.wire::<false>();
    let last = Q::BIND.wire::<CLOSE>();
    let total = record
        .len()
        .saturating_mul(N - 1)
        .saturating_add(last.len());
    // SAFETY: this span exclusively owns the suffix through publication.
    let spare = unsafe { buffer::raw::Target::spare(span) };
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
    let (copies, end) = spare[..total].split_at_mut(total - last.len());
    for copy in copies.chunks_exact_mut(record.len()) {
        copy.write_copy_of_slice(record);
    }
    end.write_copy_of_slice(last);
    // SAFETY: every admitted byte belongs to one of the complete copied frames.
    unsafe { buffer::raw::Target::complete(span, total) };
    Ok(())
}
