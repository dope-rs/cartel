use crate::request::{
    Bulk, Error,
    batch::{Meter, Payload},
    encode::{Length, Writer, add_count, digits},
};

use std::num::NonZero;

pub struct Items<I, const W: usize, C = NonZero<usize>> {
    declared: C,
    items: I,
}

impl<I, const W: usize, C> Items<I, W, C> {
    pub(crate) fn new(declared: C, items: I) -> Self {
        Self { declared, items }
    }
}

pub(crate) trait Spread {
    fn rows(&self) -> usize;
}

impl<I, const W: usize, C: Copy + Into<usize>> Spread for Items<I, W, C> {
    fn rows(&self) -> usize {
        self.declared.into()
    }
}

pub struct Counted<I> {
    rows: I,
    declared: usize,
    actual: usize,
}

impl<I: Iterator> Counted<I> {
    pub const fn new(declared: usize, rows: I) -> Self {
        Self {
            rows,
            declared,
            actual: 0,
        }
    }
}

impl<I: Iterator> Iterator for Counted<I> {
    type Item = Result<I::Item, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        let declared = self.declared;
        if self.actual == declared {
            return self.rows.next().is_some().then(|| {
                Err(Error::Items {
                    declared,
                    actual: add_count(declared, 1)?,
                })
            });
        }
        let row = self.rows.next().ok_or(Error::Items {
            declared,
            actual: self.actual,
        });
        self.actual += 1;
        Some(row)
    }
}

pub trait Output: Sized {
    fn parts<const N: usize>(&mut self, parts: [&[u8]; N]) -> Result<(), Error>;
    fn bulk<const KEYS: bool>(&mut self, value: &(impl Bulk + ?Sized)) -> Result<(), Error>;

    fn put(mut self, value: &[u8]) -> Result<Self, Error> {
        self.parts([value])?;
        Ok(self)
    }
}

impl Output for Length {
    fn parts<const N: usize>(&mut self, parts: [&[u8]; N]) -> Result<(), Error> {
        let len = parts
            .into_iter()
            .try_fold(0, |len, part| add_count(len, part.len()))?;
        *self = if N == 1 {
            self.field(digits(len as u64), len)?
        } else {
            Length::bulk(*self, len)?
        };
        Ok(())
    }

    fn bulk<const KEYS: bool>(&mut self, value: &(impl Bulk + ?Sized)) -> Result<(), Error> {
        *self = if KEYS && let Some(bytes) = value.contiguous() {
            self.put(bytes)?
        } else {
            Length::bulk(*self, value.len())?
        };
        Ok(())
    }
}

impl Output for &mut Writer {
    fn parts<const N: usize>(&mut self, parts: [&[u8]; N]) -> Result<(), Error> {
        if let [value] = parts.as_slice() {
            self.bytes(value)
        } else {
            self.joined(parts)
        }
    }

    fn bulk<const KEYS: bool>(&mut self, value: &(impl Bulk + ?Sized)) -> Result<(), Error> {
        if KEYS && let Some(bytes) = value.contiguous() {
            self.bytes(bytes)
        } else {
            Writer::bulk(self, value)
        }
    }
}

impl Output for usize {
    fn parts<const N: usize>(&mut self, parts: [&[u8]; N]) -> Result<(), Error> {
        for part in parts {
            *self = add_count(*self, part.len())?;
        }
        Ok(())
    }

    fn bulk<const KEYS: bool>(&mut self, value: &(impl Bulk + ?Sized)) -> Result<(), Error> {
        *self = add_count(*self, value.len())?;
        Ok(())
    }
}

trait Row<const W: usize> {
    fn write<T: Output>(self, out: T) -> Result<T, Error>;
}

impl<T: AsRef<[u8]>, const W: usize> Row<W> for [T; W] {
    fn write<D: Output>(self, out: D) -> Result<D, Error> {
        self.into_iter()
            .try_fold(out, |out, value| out.put(value.as_ref()))
    }
}

impl<K: AsRef<[u8]>, V: AsRef<[u8]>> Row<2> for (K, V) {
    fn write<T: Output>(self, out: T) -> Result<T, Error> {
        let (key, value) = self;
        out.put(key.as_ref())?.put(value.as_ref())
    }
}

impl<I: Clone + Iterator, const W: usize, C: Copy + Into<usize>> Payload for Items<I, W, C>
where
    I::Item: Row<W>,
{
    type Scratch = ();
    const SCRATCH: Self::Scratch = ();
    type Ready<'a> = Self;

    fn prepare(self, meter: &mut impl Meter, _: &mut ()) -> Result<Self, Error> {
        if let Some(len) = meter.length() {
            *len = Counted::new(self.declared.into(), self.items.clone())
                .try_fold(*len, |out, row| row?.write(out))?;
        }
        Ok(self)
    }

    fn write(out: &mut Writer, rows: Self) -> Result<(), Error> {
        Counted::new(rows.declared.into(), rows.items)
            .try_fold(out, |out, row| row?.write(out))
            .map(drop)
    }
}
