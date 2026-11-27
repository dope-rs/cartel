use crate::protocol::parser::{frame, storage};
use cartel_core::reply::retain;
use std::{iter, marker, mem, str};

pub enum VisitError<B, E, D> {
    Value { value: B, error: E },
    Domain(D),
}

pub struct Rejected<'arena, 'region, E> {
    pub(crate) frame: (
        frame::Selected<'region, 2>,
        Option<retain::Bytes<'arena, 'region>>,
    ),
    pub(crate) index: usize,
    pub(crate) error: E,
}

impl<E> Rejected<'_, '_, E> {
    pub fn index(&self) -> usize {
        self.index
    }

    pub fn error(&self) -> &E {
        &self.error
    }

    pub fn values(&self) -> (&[u8], &[u8]) {
        let [first, second] = self.frame.0.values();
        (first, second)
    }
}

/// Validated member/score replies exposed without retaining each member.
pub struct ScoredBulks<'s, 'arena, 'region>(
    pub(crate)  retain::Retained<
        'arena,
        'region,
        frame::Stored<'s, 'region, storage::Region<'s, storage::Scored>>,
    >,
);

/// Invalid member text together with the unchanged scored reply owner.
pub struct TextError<S> {
    pub value: S,
    pub index: usize,
    pub error: str::Utf8Error,
}

impl<'s, 'arena, 'region> ScoredBulks<'s, 'arena, 'region> {
    pub fn try_text(self) -> Result<ScoredText<'s, 'arena, 'region>, TextError<Self>> {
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

    pub fn iter(&self) -> ScoredIter<'_, 's, 'arena, 'region> {
        ScoredIter(self.0.value().iter(), marker::PhantomData)
    }
}

/// Scored members whose UTF-8 proof retains the original immutable frame and tape.
#[repr(transparent)]
pub struct ScoredText<'s, 'arena, 'region>(ScoredBulks<'s, 'arena, 'region>);

impl<'s, 'arena, 'region> ScoredText<'s, 'arena, 'region> {
    pub fn iter(&self) -> TextIter<'_, 's, 'arena, 'region> {
        TextIter(self.0.iter())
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

impl<'a, 's, 'arena, 'region> IntoIterator for &'a ScoredBulks<'s, 'arena, 'region> {
    type Item = (&'a [u8], f64);
    type IntoIter = ScoredIter<'a, 's, 'arena, 'region>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

pub struct TextIter<'a, 's, 'arena, 'region>(ScoredIter<'a, 's, 'arena, 'region>);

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

impl<'a, 's, 'arena, 'region> IntoIterator for &'a ScoredText<'s, 'arena, 'region> {
    type Item = (&'a str, f64);
    type IntoIter = TextIter<'a, 's, 'arena, 'region>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

const _: [(); 10 * mem::size_of::<usize>()] = [(); mem::size_of::<ScoredBulks<'_, '_, '_>>()];
const _: [(); 10 * mem::size_of::<usize>()] =
    [(); mem::size_of::<Option<ScoredBulks<'_, '_, '_>>>()];
const _: () = {
    assert!(mem::size_of::<ScoredText<'_, '_, '_>>() == mem::size_of::<ScoredBulks<'_, '_, '_>>());
    assert!(
        mem::size_of::<Option<ScoredText<'_, '_, '_>>>()
            == mem::size_of::<ScoredText<'_, '_, '_>>()
    );
};
