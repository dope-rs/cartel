use crate::protocol::{Offset, Reason, Text, Wire};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Code<'a>(&'a str);

impl<'a> Code<'a> {
    pub(super) const LEN: u32 = 5;

    pub(super) const fn from_valid(value: &'a str) -> Self {
        Self(value)
    }

    pub(crate) fn try_new(value: Text<'a>) -> Result<Self, Reason> {
        let bytes = Wire::from(value);
        let actual = bytes.length();
        for (offset, &byte) in bytes.as_slice().iter().enumerate() {
            if !byte.is_ascii_uppercase() && !byte.is_ascii_digit() {
                return Err(Reason::DiagnosticSqlstateByte {
                    actual,
                    offset: Offset::from_u32(offset as u32),
                    byte,
                });
            }
        }
        if actual.get() != Self::LEN {
            return Err(Reason::DiagnosticSqlstateLength { actual });
        }
        Ok(Self(value.as_str()))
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
