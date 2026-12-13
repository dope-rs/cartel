pub(crate) mod bind;
mod error;
mod writer;

pub use error::Error;
pub use writer::Writer;

use o3::buffer::pool::pattern;
use std::marker::PhantomData;

pub(crate) struct Capacity<I>(PhantomData<fn(I) -> I>);

impl pattern::Bound for Capacity<()> {
    const MAX: usize = 0;
}

impl<I: crate::port::Instance> pattern::Bound for Capacity<I> {
    const MAX: usize = I::MIN_REQUEST_BYTES;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Scope {
    Frame,
    Preparation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Position {
    pub group: u32,
    pub query: u32,
}

use crate::protocol::messages;

pub(crate) const SYNC: &[u8; 5] = &[messages::Fe::SYNC, 0, 0, 0, 4];
const EXECUTE: &[u8; 10] = &[messages::Fe::EXECUTE, 0, 0, 0, 9, 0, 0, 0, 0, 0];

pub(crate) const fn put<'a>(tail: &'a mut [u8], bytes: &[u8]) -> &'a mut [u8] {
    let (dest, rest) = tail.split_at_mut(bytes.len());
    dest.copy_from_slice(bytes);
    rest
}

pub(crate) const fn parse<'a>(
    out: &'a mut [u8],
    name: &str,
    sql: &str,
    mut oids: &[u32],
    length: i32,
) -> &'a mut [u8] {
    let mut tail = put(out, &[messages::Fe::PARSE]);
    tail = put(tail, &length.to_be_bytes());
    tail = put(tail, name.as_bytes());
    tail = put(tail, &[0]);
    tail = put(tail, sql.as_bytes());
    tail = put(tail, &[0]);
    tail = put(tail, &(oids.len() as i16).to_be_bytes());
    while let Some((&oid, rest)) = oids.split_first() {
        tail = put(tail, &oid.to_be_bytes());
        oids = rest;
    }
    tail
}

pub(crate) const fn wire_length<const FRAME: bool>(actual: usize) -> Result<i32, Error> {
    if actual <= i32::MAX as usize {
        Ok(actual as i32)
    } else if FRAME {
        Err(Error::FrameLength { actual })
    } else {
        Err(Error::ValueLength { actual })
    }
}
