use std::{fmt, num};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Report(Box<Text>);

#[derive(Clone, Debug, Eq, PartialEq)]
struct Text {
    text: String,
    ends: [usize; 9],
    position: Option<num::NonZeroU32>,
}

/// the fields that are kept, by their letters in the protocol: `V`, or `S` from a server before 9.6
const KEPT: [u8; 9] = *b"CMVDHntcs";

fn slot(tag: u8) -> Option<usize> {
    KEPT.iter().position(|one| *one == tag)
}

impl Report {
    pub(crate) fn read(mut body: &[u8]) -> Result<Self, crate::Error> {
        use crate::wire::state;
        let mut parts = [b"".as_slice(); 9];
        let mut position = None;
        loop {
            use crate::wire::field;
            let (&tag, rest) = body
                .split_first()
                .ok_or(crate::Error::Broken("unterminated ErrorResponse"))?;
            if tag == 0 {
                if !rest.is_empty() {
                    return Err(crate::Error::Broken("trailing ErrorResponse data"));
                }
                break;
            }
            body = rest;
            let bytes = field(&mut body)?;
            if tag == b'P' {
                use o3::proof::decimal::{Entire, Liberal, Parsing, Signless};
                position = Some(
                    Parsing::<num::NonZeroU32, Signless, Liberal, Entire>::parse(bytes)
                        .or(Err(crate::Error::Broken("invalid error position")))?,
                );
            }
            if let Some(at) = slot(if tag == b'S' { b'V' } else { tag })
                && (tag != b'S' || parts[at].is_empty())
            {
                parts[at] = bytes;
            }
        }
        state(parts[0])?;
        if parts[1].is_empty() {
            return Err(crate::Error::Broken("missing error message"));
        }
        let mut text = String::with_capacity(parts.iter().map(|part| part.len()).sum());
        let ends = parts.map(|part| {
            text.push_str(&String::from_utf8_lossy(part));
            text.len()
        });
        Ok(Self(Box::new(Text {
            text,
            ends,
            position,
        })))
    }

    pub(crate) fn is_fatal(&self) -> bool {
        matches!(self.severity(), Some("FATAL" | "PANIC"))
    }

    /// said at a login: the server is there, and has no place for us yet
    pub(crate) fn is_away(&self) -> bool {
        matches!(self.code(), "57P01" | "57P02" | "57P03" | "53300")
    }

    pub(crate) fn is_passing(&self) -> bool {
        let code = self.code();
        matches!(code.get(..2), Some("08" | "40" | "53" | "57" | "58" | "XX"))
            || matches!(code, "55P03" | "55006")
    }

    pub fn code(&self) -> &str {
        &self.0.text[..self.0.ends[0]]
    }

    pub fn message(&self) -> &str {
        &self.0.text[self.0.ends[0]..self.0.ends[1]]
    }

    fn part(&self, tag: u8) -> Option<&str> {
        let at = slot(tag)?;
        match &self.0.text[self.0.ends[at - 1]..self.0.ends[at]] {
            "" => None,
            part => Some(part),
        }
    }

    pub fn severity(&self) -> Option<&str> {
        self.part(b'V')
    }

    pub fn detail(&self) -> Option<&str> {
        self.part(b'D')
    }

    pub fn hint(&self) -> Option<&str> {
        self.part(b'H')
    }

    pub fn constraint(&self) -> Option<&str> {
        self.part(b'n')
    }

    pub fn table(&self) -> Option<&str> {
        self.part(b't')
    }

    pub fn column(&self) -> Option<&str> {
        self.part(b'c')
    }

    pub fn schema(&self) -> Option<&str> {
        self.part(b's')
    }

    pub fn position(&self) -> Option<u32> {
        self.0.position.map(num::NonZeroU32::get)
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())?;
        if let Some(name) = self.constraint() {
            write!(f, " ({name})")?;
        }
        Ok(())
    }
}
