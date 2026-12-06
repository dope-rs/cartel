use crate::schema::retained::Input;
use cartel_core::Bytes;
use o3::{buffer, mem::rc};
use std::num::NonZero;

pub(super) mod value;

pub(super) fn project<'p, 'd>(input: Input<'_, 'p, 'd, &str>) -> Result<Bytes<'p, 'd>, rc::Error> {
    let Some(length) = NonZero::new(input.value.len() as u32) else {
        return Ok(Bytes::default());
    };
    let start = input.value.as_ptr().addr() - input.source.as_ptr().addr();
    // SAFETY: the decoder borrowed this field from the same u32-bounded wire payload.
    Bytes::try_project(unsafe { buffer::raw::Input::from_parts(input.source, (start, length)) })
}
