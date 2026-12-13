use std::num::NonZero;

use o3::buffer::{bytes::bounded, storage::Str};

use crate::port::replies::Row;
use crate::protocol::{Length, Number, Offset, Reason, Text, TextError, Utf8, frame};

/// Borrowed wire bytes whose original admission bounds every projection by u32.
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Wire<'a>(&'a [u8]);

impl<'a> From<Text<'a>> for Wire<'a> {
    fn from(text: Text<'a>) -> Self {
        Self(text.as_str().as_bytes())
    }
}

impl<'a, S: ?Sized> From<&frame::Payload<'a, S>> for Wire<'a> {
    fn from(payload: &frame::Payload<'a, S>) -> Self {
        Self(payload.as_slice())
    }
}

impl<'a, S: AsRef<[u8]>> From<&'a Row<S>> for Wire<'a> {
    fn from(row: &'a Row<S>) -> Self {
        Self(row.as_slice())
    }
}

impl<'a> Wire<'a> {
    pub(crate) const fn from_raw(
        value: bounded::raw::Input<&'a [u8], { u32::MAX as usize }>,
    ) -> Self {
        Self(value.into_prefix().as_slice())
    }

    pub fn try_new(bytes: &'a [u8]) -> Result<Self, crate::Error> {
        Length::try_new(bytes.len())?;
        Ok(Self(bytes))
    }

    pub const fn as_slice(&self) -> &'a [u8] {
        self.0
    }

    pub const fn len(self) -> usize {
        self.0.len()
    }

    pub const fn is_empty(self) -> bool {
        self.0.is_empty()
    }

    pub const fn length(self) -> Length {
        Length::from_u32(self.0.len() as u32)
    }

    pub fn split_first(self) -> Option<(u8, Self)> {
        self.0.split_first().map(|(head, tail)| (*head, Self(tail)))
    }

    pub fn split_array<const N: usize>(self) -> Option<(&'a [u8; N], Self)> {
        self.0
            .split_first_chunk()
            .map(|(head, tail)| (head, Self(tail)))
    }

    pub fn split_at(self, mid: usize) -> Option<(Self, Self)> {
        self.0
            .split_at_checked(mid)
            .map(|(head, tail)| (Self(head), Self(tail)))
    }

    pub fn split_byte(self, byte: u8) -> Option<(Self, Self)> {
        let mut parts = self.0.splitn(2, |value| *value == byte);
        Some((Self(parts.next()?), Self(parts.next()?)))
    }

    pub(crate) fn try_position(value: &'a str, kind: u8) -> Result<(), Reason> {
        Self(value.as_bytes()).try_positive::<false>(kind, 0)?;
        Ok(())
    }

    pub(super) fn try_rounds(self, start: u32) -> Result<NonZero<u32>, Reason> {
        self.try_positive::<true>(b'i', start)
    }

    fn try_positive<const ITERATION: bool>(
        self,
        kind: u8,
        start: u32,
    ) -> Result<NonZero<u32>, Reason> {
        let reason = |error| {
            if ITERATION {
                Reason::Iteration { error }
            } else {
                Reason::DiagnosticPosition { kind, error }
            }
        };
        match self.0 {
            [] => return Err(reason(Number::Empty)),
            [b'0', rest @ ..] if ITERATION => {
                return Err(reason(if rest.is_empty() {
                    Number::Zero
                } else {
                    Number::LeadingZero {
                        offset: Offset::from_u32(start),
                    }
                }));
            }
            _ => {}
        }
        let mut value = 0u32;
        for (index, &byte) in self.0.iter().enumerate() {
            let offset = Offset::from_u32(start + index as u32);
            let digit = u32::from(byte).wrapping_sub(u32::from(b'0'));
            if digit >= 10 {
                return Err(reason(Number::Invalid { offset, byte }));
            }
            let next = u64::from(value) * 10 + u64::from(digit);
            let Ok(next) = u32::try_from(next) else {
                return Err(reason(Number::Overflow { offset, byte }));
            };
            value = next;
        }
        NonZero::new(value).ok_or_else(|| reason(Number::Zero))
    }

    pub fn try_text(self) -> Result<Text<'a>, TextError> {
        match Str::try_utf8(self.0) {
            Ok(text) => Ok(Text(text)),
            Err((valid, error)) => Err(TextError {
                valid: Length::from_u32(valid as u32),
                error: Utf8::from_error(error),
            }),
        }
    }
}

const _: () = assert!(size_of::<Wire<'static>>() == size_of::<&[u8]>());
