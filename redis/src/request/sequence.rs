use crate::request::{
    Error,
    batch::Payload,
    encode::{Length, Writer, check_items, next_item},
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

pub(crate) trait Output<R, const W: usize> {
    fn row(&mut self, value: R) -> Result<(), Error>;
}

impl<T: AsRef<[u8]>, const W: usize> Output<[T; W], W> for Length {
    fn row(&mut self, values: [T; W]) -> Result<(), Error> {
        for value in values {
            *self = self.bulk(value.as_ref().len())?;
        }
        Ok(())
    }
}

impl<T: AsRef<[u8]>, const W: usize> Output<[T; W], W> for Writer {
    fn row(&mut self, values: [T; W]) -> Result<(), Error> {
        for value in values {
            self.bytes(value.as_ref())?;
        }
        Ok(())
    }
}

impl<K: AsRef<[u8]>, V: AsRef<[u8]>> Output<(K, V), 2> for Length {
    fn row(&mut self, (key, value): (K, V)) -> Result<(), Error> {
        *self = self.bulk(key.as_ref().len())?.bulk(value.as_ref().len())?;
        Ok(())
    }
}

impl<K: AsRef<[u8]>, V: AsRef<[u8]>> Output<(K, V), 2> for Writer {
    fn row(&mut self, (key, value): (K, V)) -> Result<(), Error> {
        self.bytes(key.as_ref())?;
        self.bytes(value.as_ref())
    }
}

impl<I: Iterator, const W: usize, C: Copy + Into<usize>> Items<I, W, C> {
    pub(crate) fn write(self, out: &mut impl Output<I::Item, W>) -> Result<(), Error> {
        let declared = self.declared.into();
        let mut actual = 0;
        for row in self.items {
            actual = next_item(declared, actual)?;
            out.row(row)?;
        }
        check_items(declared, actual)
    }

    pub(crate) fn length(&self, mut length: Length) -> Result<Length, Error>
    where
        I: Clone,
        Length: Output<I::Item, W>,
    {
        Self::new(self.declared, self.items.clone()).write(&mut length)?;
        Ok(length)
    }
}

impl<I: Clone + Iterator, const W: usize> Payload for Items<I, W>
where
    Length: Output<I::Item, W>,
    Writer: Output<I::Item, W>,
{
    type Scratch = ();
    const SCRATCH: Self::Scratch = ();
    type Measured<'a> = ();

    fn measure(&self, len: Length, _: &mut ()) -> Result<(Length, ()), Error> {
        Ok((self.length(len)?, ()))
    }

    fn write(self, out: &mut Writer, (): ()) -> Result<(), Error> {
        self.write(out)
    }
}
