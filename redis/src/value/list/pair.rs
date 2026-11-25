use crate::protocol::parser::{frame, storage};
use crate::value::source::{Pairs as _, Scored as _, ScoredText as _};
use crate::value::{self, list, list::bulks, reply, source};
use cartel_core::reply::retain;
use std::{iter, marker, mem, str};

pub enum VisitError<B, E, D> {
    Value { value: B, error: E },
    Domain(D),
}

pub struct Rejected<'s, 'arena, 'region, E> {
    frame: (
        frame::Selected<'region, 2>,
        Option<retain::Bytes<'arena, 'region>>,
    ),
    index: usize,
    error: E,
    source: marker::PhantomData<storage::Region<'s, storage::Bulk<2>>>,
}

impl<E> source::Sealed for Rejected<'_, '_, '_, E> {}

impl<E> source::PairRejected for Rejected<'_, '_, '_, E> {
    type Error = E;

    fn index(&self) -> usize {
        self.index
    }

    fn error(&self) -> &E {
        &self.error
    }

    fn values(&self) -> (&[u8], &[u8]) {
        let [first, second] = self.frame.0.values();
        (first, second)
    }
}

impl<'s, 'arena, 'region> source::Pairs for bulks::Chunks<'s, 'arena, 'region, 2> {
    type Iter<'a>
        = Iter<'a, 's, 'arena, 'region>
    where
        Self: 'a;
    type Rejected<E> = Rejected<'s, 'arena, 'region, E>;

    fn iter(&self) -> Self::Iter<'_> {
        Iter(self.0.stored.iter(), marker::PhantomData)
    }

    fn try_check<E>(
        self,
        mut check: impl FnMut(&[u8], &[u8]) -> Result<(), E>,
    ) -> Result<Self, Self::Rejected<E>> {
        let list::Lease { stored, keep } = self.0;
        stored.with(|frame, nodes| {
            let mut cursor = nodes.cursor();
            let mut index = 0;
            while let Some(batch) = cursor.batch::<2>() {
                let read = nodes.read(batch);
                cursor = read.cursor;
                let [first, second] = read.value;
                if let Err(error) = check(frame.slice(first), frame.slice(second)) {
                    return Err(Rejected {
                        frame: (frame.select(read.value), keep.into_parts().0),
                        index,
                        error,
                        source: marker::PhantomData,
                    });
                }
                index += 1;
            }
            Ok(Self(list::Lease {
                stored: frame.store(nodes),
                keep,
            }))
        })
    }
}

impl<'s, 'arena, 'region> bulks::Chunks<'s, 'arena, 'region, 2> {
    pub(crate) fn try_decode<const ID: u8>(
        reply: value::Reply<'s, 'arena, 'region>,
    ) -> Result<
        Self,
        reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>,
    > {
        list::Lease::top(reply)?.bulks::<2, ID>().map(Self)
    }
}

pub struct Iter<'a, 's, 'arena, 'region>(
    frame::Iter<'a, 's, 'region, storage::Bulk<2>>,
    marker::PhantomData<&'arena ()>,
);

impl<'a> Iterator for Iter<'a, '_, '_, '_> {
    type Item = (&'a [u8], &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|[first, second]| (first, second))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.0.remaining() as usize / 2;
        (len, Some(len))
    }
}

impl iter::FusedIterator for Iter<'_, '_, '_, '_> {}

impl<'a, 's, 'arena, 'region> IntoIterator
    for &'a bulks::Chunks<'s, 'arena, 'region, 2>
{
    type Item = (&'a [u8], &'a [u8]);
    type IntoIter = Iter<'a, 's, 'arena, 'region>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Validated member/score replies exposed without retaining each member.
pub struct ScoredBulks<'s, 'arena, 'region>(
    list::Lease<'s, 'arena, 'region, storage::Scored>,
);

/// Invalid member text together with the unchanged scored reply owner.
pub struct TextError<S> {
    pub value: S,
    pub index: usize,
    pub error: str::Utf8Error,
}

impl source::Sealed for ScoredBulks<'_, '_, '_> {}

impl<'s, 'arena, 'region> source::Scored for ScoredBulks<'s, 'arena, 'region> {
    type Text = ScoredText<'s, 'arena, 'region>;
    type Iter<'a>
        = ScoredIter<'a, 's, 'arena, 'region>
    where
        Self: 'a;

    fn try_text(self) -> Result<Self::Text, TextError<Self>> {
        for (index, (member, _)) in self.iter().enumerate() {
            if let Err(error) = str::from_utf8(member) {
                return Err(TextError {
                    value: self,
                    index,
                    error,
                });
            }
        }
        Ok(ScoredText(self))
    }

    fn iter(&self) -> Self::Iter<'_> {
        ScoredIter(self.0.stored.iter(), marker::PhantomData)
    }
}

/// Scored members whose UTF-8 proof retains the original immutable frame and tape.
#[repr(transparent)]
pub struct ScoredText<'s, 'arena, 'region>(ScoredBulks<'s, 'arena, 'region>);

impl source::Sealed for ScoredText<'_, '_, '_> {}

impl<'s, 'arena, 'region> source::ScoredText
    for ScoredText<'s, 'arena, 'region>
{
    type Iter<'a>
        = TextIter<'a, 's, 'arena, 'region>
    where
        Self: 'a;

    fn iter(&self) -> Self::Iter<'_> {
        TextIter(self.0.iter())
    }
}

impl<'s, 'arena, 'region> ScoredBulks<'s, 'arena, 'region> {
    pub(crate) fn try_decode<const ID: u8>(
        reply: value::Reply<'s, 'arena, 'region>,
    ) -> Result<
        Self,
        reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>,
    > {
        list::Lease::top(reply)?.scored().map(Self)
    }
}

pub struct ScoredIter<'a, 's, 'arena, 'region>(
    frame::Iter<'a, 's, 'region, storage::Scored>,
    marker::PhantomData<&'arena ()>,
);

impl<'a> Iterator for ScoredIter<'a, '_, '_, '_> {
    type Item = (&'a [u8], f64);

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.0.remaining() as usize / 2;
        (len, Some(len))
    }
}

impl iter::FusedIterator for ScoredIter<'_, '_, '_, '_> {}

impl<'a, 's, 'arena, 'region> IntoIterator
    for &'a ScoredBulks<'s, 'arena, 'region>
{
    type Item = (&'a [u8], f64);
    type IntoIter = ScoredIter<'a, 's, 'arena, 'region>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

pub struct TextIter<'a, 's, 'arena, 'region>(
    ScoredIter<'a, 's, 'arena, 'region>,
);

impl<'a> Iterator for TextIter<'a, '_, '_, '_> {
    type Item = (&'a str, f64);

    fn next(&mut self) -> Option<Self::Item> {
        let (member, score) = self.0.next()?;
        // SAFETY: construction validated every member of this unchanged retained frame.
        Some((unsafe { str::from_utf8_unchecked(member) }, score))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl iter::FusedIterator for TextIter<'_, '_, '_, '_> {}

impl<'a, 's, 'arena, 'region> IntoIterator
    for &'a ScoredText<'s, 'arena, 'region>
{
    type Item = (&'a str, f64);
    type IntoIter = TextIter<'a, 's, 'arena, 'region>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

const _: [(); 10 * mem::size_of::<usize>()] = [(); mem::size_of::<bulks::Chunks<'_, '_, '_, 2>>()];
const _: [(); 10 * mem::size_of::<usize>()] =
    [(); mem::size_of::<Option<bulks::Chunks<'_, '_, '_, 2>>>()];
const _: [(); 10 * mem::size_of::<usize>()] = [(); mem::size_of::<ScoredBulks<'_, '_, '_>>()];
const _: [(); 10 * mem::size_of::<usize>()] =
    [(); mem::size_of::<Option<ScoredBulks<'_, '_, '_>>>()];
const _: () = {
    assert!(
        mem::size_of::<ScoredText<'_, '_, '_>>()
            == mem::size_of::<ScoredBulks<'_, '_, '_>>()
    );
    assert!(
        mem::size_of::<Option<ScoredText<'_, '_, '_>>>()
            == mem::size_of::<ScoredText<'_, '_, '_>>()
    );
};
