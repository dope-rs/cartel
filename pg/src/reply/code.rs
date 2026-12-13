use crate::{
    protocol::{Length, Offset, Reason},
    reply,
};
use o3::buffer::storage::text::tagged;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Code<'a>(&'a str);

impl<'a> Code<'a> {
    pub(crate) const LEN: usize = 5;

    pub(super) const fn from_valid(value: &'a str) -> Self {
        Self(value)
    }

    pub(super) fn try_bind<S: ?Sized>(
        end: tagged::End<'a, S, b'C'>,
    ) -> Result<(Self, reply::Plan<'a, S>), Reason> {
        let value = end.fixed();
        for (offset, &byte) in value.as_bytes().iter().enumerate() {
            if !byte.is_ascii_uppercase() && !byte.is_ascii_digit() {
                return Err(Reason::DiagnosticSqlstateByte {
                    actual: Length::from_u32(value.len() as u32),
                    offset: Offset::from_u32(offset as u32),
                    byte,
                });
            }
        }
        let payload = end
            .try_bind()
            .map_err(|actual| Reason::DiagnosticSqlstateLength {
                actual: Length::from_u32(actual as u32),
            })?;
        Ok((Self(value), reply::Plan { payload }))
    }

    pub const fn as_str(&self) -> &'a str {
        self.0
    }

    pub const fn is_transient(self) -> bool {
        matches!(
            self.0.as_bytes(),
            [b'0', b'8', ..] | [b'5', b'3' | b'7' | b'8', ..]
        )
    }
}
