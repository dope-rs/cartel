use crate::value;
use o3::{data::bytes::write, proof::decimal};
use std::num;

/// the Query message: a word of ours, by its text alone
pub(crate) struct Simple(write::Fixed<80>);

impl Simple {
    pub(crate) const COMMIT: &'static [u8] = const { &Self::fixed(&["COMMIT"]) }.bytes();
    pub(crate) const ROLLBACK: &'static [u8] = const { &Self::fixed(&["ROLLBACK"]) }.bytes();

    pub(crate) const fn fixed(parts: &[&str]) -> Self {
        let (mut size, mut rest) = (5, parts);
        while let [part, tail @ ..] = rest {
            size += part.len();
            rest = tail;
        }
        let mut out = write::Fixed::new(&[b'Q', 0, 0, 0, size as u8]);
        rest = parts;
        while let [part, tail @ ..] = rest {
            out = out.and(part.as_bytes());
            rest = tail;
        }
        Self(out.and(b"\0"))
    }

    pub(crate) const fn bytes(&'static self) -> &'static [u8] {
        self.0.as_bytes()
    }

    pub(crate) fn query<T: write::Phrase>(text: T) -> Result<impl write::Phrase, value::Refused> {
        use crate::wire::length;
        let size = length(5 + text.size())?;
        Ok((b"Q", (size, (text, b"\0"))))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Point {
    Save,
    Rollback,
    Release,
}

impl Point {
    pub(crate) const fn at(self, depth: num::NonZeroU8) -> (&'static str, decimal::Number) {
        let text = match self {
            Self::Save => "SAVEPOINT s",
            Self::Rollback => "ROLLBACK TO SAVEPOINT s",
            Self::Release => "RELEASE SAVEPOINT s",
        };
        (text, decimal::Number::literal(depth.get() as usize))
    }
}
