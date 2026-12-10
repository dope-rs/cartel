use crate::protocol;
use std::{marker, mem, num};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Frame;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Value;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Bound<K> {
    value: num::NonZero<u32>,
    brand: marker::PhantomData<K>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(C)]
pub struct Exceeded<K> {
    low: u64,
    capacity: num::NonZero<u32>,
    high: u8,
    brand: marker::PhantomData<K>,
}

#[derive(Clone, Copy)]
pub(crate) struct End(num::NonZero<u32>);

#[derive(Clone, Copy)]
pub(crate) struct Body {
    end: End,
    start: End,
}

#[derive(Clone, Copy)]
pub(super) struct Line {
    pub(super) kind: protocol::Line,
    pub(super) start: End,
    pub(super) slot: num::NonZero<u32>,
    pub(super) scan: usize,
}

impl<K> Bound<K> {
    pub(crate) const fn new(value: num::NonZero<u32>) -> Self {
        Self {
            value,
            brand: marker::PhantomData,
        }
    }

    pub const fn get(self) -> usize {
        self.value.get() as usize
    }

    pub(crate) const fn consumed(self) -> num::NonZero<u32> {
        self.value
    }

    pub(super) fn position(self, used: u128) -> Result<num::NonZero<u32>, Exceeded<K>> {
        if used >= u128::from(self.value.get()) {
            return Err(Exceeded {
                low: used as u64,
                capacity: self.value,
                high: (used >> 64) as u8,
                brand: marker::PhantomData,
            });
        }
        Ok(num::NonZero::<u32>::MIN.saturating_add(used as u32))
    }
}

impl<K> Exceeded<K> {
    pub const fn required(self) -> num::NonZero<u128> {
        let required = self.low as u128 | ((self.high as u128) << 64);
        num::NonZero::<u128>::MIN.saturating_add(required)
    }

    pub const fn capacity(self) -> num::NonZero<u32> {
        self.capacity
    }
}

impl Bound<Frame> {
    pub(super) fn next(self, used: u64) -> Result<End, Exceeded<Frame>> {
        self.position(used.into()).map(End)
    }

    pub(super) fn line(self, start: End, bytes: &[u8]) -> Result<Body, Exceeded<Frame>> {
        let end = self.next(u64::from(start.count().get()) + bytes.len() as u64 + 1)?;
        Ok(Body { end, start })
    }

    pub(super) fn body(self, start: End, length: u64) -> Result<Body, Exceeded<Frame>> {
        let end = End(self.position(u128::from(length) + u128::from(start.count().get()) + 1)?);
        Ok(Body { end, start })
    }
}

impl Bound<Value> {
    pub(super) fn array(
        self,
        slot: num::NonZero<u32>,
        declared: u128,
    ) -> Result<Option<num::NonZero<u32>>, Exceeded<Value>> {
        self.position(declared + u128::from(slot.get() - 1))?;
        Ok(num::NonZero::new(declared as u32))
    }
}

impl End {
    pub(super) const FIRST: Self = Self(num::NonZero::<u32>::MIN);

    pub(super) const fn count(self) -> num::NonZero<u32> {
        self.0
    }

    pub(super) const fn get(self) -> usize {
        self.0.get() as usize
    }
}

impl Body {
    pub(super) const fn start(self) -> u32 {
        self.start.count().get()
    }

    pub(super) const fn end(self) -> End {
        self.end
    }

    pub(super) const fn stop(self) -> u32 {
        self.end.count().get() - 2
    }
}

impl Line {
    pub(super) fn new(kind: protocol::Line, start: End, slot: num::NonZero<u32>) -> Self {
        Self {
            kind,
            start,
            slot,
            scan: 0,
        }
    }
}

pub(super) const DEPTH: num::NonZero<u8> = {
    assert!(super::MAX_DEPTH != 0 && super::MAX_DEPTH < u8::MAX as usize);
    num::NonZero::<u8>::MIN.saturating_add(super::MAX_DEPTH as u8 - 1)
};

pub(super) const OVER_DEPTH: num::NonZero<u8> = DEPTH.saturating_add(1);

const _: [(); 4] = [(); mem::size_of::<Bound<Frame>>()];
const _: [(); 4] = [(); mem::size_of::<Bound<Value>>()];
const _: [(); 4] = [(); mem::size_of::<End>()];
const _: [(); 8] = [(); mem::size_of::<Body>()];
const _: [(); 4] = [(); mem::size_of::<Option<num::NonZero<u32>>>()];
const _: [(); 16] = [(); mem::size_of::<Exceeded<Frame>>()];
const _: [(); 16] = [(); mem::size_of::<Exceeded<Value>>()];
