use o3::{
    data::bytes::write::{self, Scribe as _},
    proof::{decimal, width},
};
use std::{num, time};

/// the place of one word
pub struct Slot<'o, 'b>(&'o mut write::Window<'b>);

pub struct Written(());

pub struct Words<'o, 'b> {
    pub(super) out: &'o mut write::Window<'b>,
    pub(super) count: usize,
}

pub trait Argument {
    fn write(&self, slot: Slot<'_, '_>) -> Result<Written, crate::Error>;
}

#[expect(clippy::len_without_is_empty)]
pub trait Sequence {
    fn len(&self) -> usize;
    fn write(&self, words: &mut Words<'_, '_>) -> Result<(), crate::Error>;
}

pub(super) fn check(told: usize, written: usize) -> Result<(), crate::Error> {
    if told == written {
        Ok(())
    } else {
        Err(crate::Error::Words { told, written })
    }
}

impl Slot<'_, '_> {
    fn put(self, size: usize, word: impl write::Phrase) -> Result<Written, crate::Error> {
        let size = decimal::Printer::new(size);
        self.0.put((b"$", (size, (b"\r\n", (word, b"\r\n")))))?;
        Ok(Written(()))
    }

    pub fn text(self, word: &[u8]) -> Result<Written, crate::Error> {
        self.put(word.len(), word)
    }

    pub fn pieces<'p>(
        self,
        len: usize,
        pieces: impl IntoIterator<Item = &'p [u8]>,
    ) -> Result<Written, crate::Error> {
        let Self(out) = self;
        out.put((b"$", (decimal::Printer::new(len), b"\r\n")))?;
        let from = out.count();
        for part in pieces {
            out.put(part)?;
        }
        check(len, out.count() - from)?;
        out.put(b"\r\n")?;
        Ok(Written(()))
    }

    fn number(
        self,
        value: decimal::Printer<impl width::Bitwidth>,
    ) -> Result<Written, crate::Error> {
        let width = value.width().get();
        self.put(width, value)
    }
}

impl Words<'_, '_> {
    pub fn push(&mut self, item: &impl Argument) -> Result<(), crate::Error> {
        let Written(()) = item.write(Slot(self.out))?;
        self.count += 1;
        Ok(())
    }
}

impl<T: AsRef<[u8]> + ?Sized> Argument for &T {
    fn write(&self, slot: Slot<'_, '_>) -> Result<Written, crate::Error> {
        slot.text(self.as_ref())
    }
}

impl<A: AsRef<[u8]>, B: AsRef<[u8]>> Argument for (A, B) {
    fn write(&self, slot: Slot<'_, '_>) -> Result<Written, crate::Error> {
        let pieces = [self.0.as_ref(), self.1.as_ref()];
        slot.pieces(pieces[0].len() + pieces[1].len(), pieces)
    }
}

impl<A: AsRef<[u8]>, B: AsRef<[u8]>, C: AsRef<[u8]>> Argument for (A, B, C) {
    fn write(&self, slot: Slot<'_, '_>) -> Result<Written, crate::Error> {
        let pieces = [self.0.as_ref(), self.1.as_ref(), self.2.as_ref()];
        let len = pieces[0].len() + pieces[1].len() + pieces[2].len();
        slot.pieces(len, pieces)
    }
}

cartel_gen::each! {
    [i32, i64, u8, u32, u64]
    impl Argument for Each {
        fn write(&self, slot: Slot<'_, '_>) -> Result<Written, crate::Error> {
            slot.number(decimal::Printer::new(*self))
        }
    }
}

impl Argument for num::NonZeroU64 {
    fn write(&self, slot: Slot<'_, '_>) -> Result<Written, crate::Error> {
        self.get().write(slot)
    }
}

impl Argument for f64 {
    fn write(&self, slot: Slot<'_, '_>) -> Result<Written, crate::Error> {
        use o3::{data::bytes::write::Spill, proof::decimal::Real};
        let mut bytes = [0; 64];
        let mut text = Spill::new(&mut bytes);
        match Real::double(*self) {
            Some(number) => text.run(number),
            None if self.is_nan() => text.run("nan"),
            None if *self > 0.0 => text.run("inf"),
            None => text.run("-inf"),
        }
        slot.text(text.live())
    }
}

impl Argument for bool {
    fn write(&self, slot: Slot<'_, '_>) -> Result<Written, crate::Error> {
        slot.text(if *self { b"1" } else { b"0" })
    }
}

#[derive(Debug)]
pub enum Unit {
    M,
    Km,
    Mi,
    Ft,
}

impl Argument for Unit {
    fn write(&self, slot: Slot<'_, '_>) -> Result<Written, crate::Error> {
        slot.text(match self {
            Self::M => b"m",
            Self::Km => b"km",
            Self::Mi => b"mi",
            Self::Ft => b"ft",
        })
    }
}

impl Argument for time::Duration {
    fn write(&self, slot: Slot<'_, '_>) -> Result<Written, crate::Error> {
        if !self.subsec_nanos().is_multiple_of(1_000_000) {
            return Err(crate::Error::Ttl(*self));
        }
        let ms = u64::try_from(self.as_millis()).map_err(|_wide| crate::Error::Ttl(*self))?;
        num::NonZeroU64::new(ms)
            .ok_or(crate::Error::Ttl(*self))?
            .write(slot)
    }
}

pub struct One<A>(pub A);
pub(super) struct Named<A>(pub &'static [u8], pub Option<A>);
pub(super) struct Count<K>(pub K);
pub(super) struct Pairs<'a, A, B>(pub &'a [(A, B)]);
pub(super) struct Points<'a, A>(pub &'a [(f64, f64, A)]);

impl<T: Sequence> Sequence for &T {
    fn len(&self) -> usize {
        T::len(self)
    }

    fn write(&self, words: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        T::write(self, words)
    }
}

impl Sequence for () {
    fn len(&self) -> usize {
        0
    }

    fn write(&self, _: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        Ok(())
    }
}

impl<A: Argument> Sequence for One<A> {
    fn len(&self) -> usize {
        1
    }

    fn write(&self, words: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        words.push(&self.0)
    }
}

impl<H: Sequence, T: Sequence> Sequence for (H, T) {
    fn len(&self) -> usize {
        self.0.len().wrapping_add(self.1.len())
    }

    fn write(&self, words: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        self.0.write(words)?;
        self.1.write(words)
    }
}

impl<A: Argument> Sequence for &[A] {
    fn len(&self) -> usize {
        <[A]>::len(self)
    }

    fn write(&self, words: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        for item in *self {
            words.push(item)?;
        }
        Ok(())
    }
}

impl<A: Argument, B: Argument> Sequence for Pairs<'_, A, B> {
    fn len(&self) -> usize {
        self.0.len() * 2
    }

    fn write(&self, words: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        for (key, value) in self.0 {
            words.push(key)?;
            words.push(value)?;
        }
        Ok(())
    }
}

impl<A: Argument, const N: usize> Sequence for [A; N] {
    fn len(&self) -> usize {
        N
    }

    fn write(&self, words: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        self.as_slice().write(words)
    }
}

impl<A: Argument> Sequence for Points<'_, A> {
    fn len(&self) -> usize {
        self.0.len() * 3
    }

    fn write(&self, words: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        for (lon, lat, member) in self.0 {
            words.push(lon)?;
            words.push(lat)?;
            words.push(member)?;
        }
        Ok(())
    }
}

impl<A: Sequence> Sequence for Option<A> {
    fn len(&self) -> usize {
        self.as_ref().map_or(0, Sequence::len)
    }

    fn write(&self, words: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        if let Some(value) = self {
            value.write(words)?;
        }
        Ok(())
    }
}

impl<A: Argument> Sequence for Named<A> {
    fn len(&self) -> usize {
        usize::from(self.1.is_some()) * 2
    }

    fn write(&self, words: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        if let Some(value) = &self.1 {
            words.push(&self.0)?;
            words.push(value)?;
        }
        Ok(())
    }
}

impl<K: Sequence> Sequence for Count<K> {
    fn len(&self) -> usize {
        self.0.len().wrapping_add(1)
    }

    fn write(&self, words: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        let told = self.0.len();
        words.push(&(told as u64))?;
        let start = words.count;
        self.0.write(words)?;
        check(told, words.count - start)
    }
}

pub(super) struct Frame<W, const N: usize, const FIXED: usize, const LIST: bool> {
    pub head: &'static [u8; N],
    pub words: W,
}

impl<W: Sequence, const N: usize, const FIXED: usize, const LIST: bool> Sequence
    for Frame<W, N, FIXED, LIST>
{
    fn len(&self) -> usize {
        FIXED.wrapping_add(self.words.len())
    }

    fn write(&self, sink: &mut Words<'_, '_>) -> Result<(), crate::Error> {
        let told = if LIST { self.len() } else { 0 };
        let start = sink.count;
        if LIST {
            let count = decimal::Printer::new(told);
            sink.out.put((b"*", (count, (b"\r\n", self.head))))?;
        } else {
            sink.out.put(self.head)?;
        }
        sink.count += FIXED;
        self.words.write(sink)?;
        if LIST {
            check(told, sink.count - start)?;
        }
        Ok(())
    }
}
