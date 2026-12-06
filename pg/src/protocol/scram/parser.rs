use crate::protocol::{Length, Offset, Reason, Wire, scram::CLIENT_NONCE_BYTES};
use crate::scram;
use o3::{alloc::BoxSliceExt as _, buffer::bytes::scope};
use std::{marker::PhantomData, num, ops::Range};

struct Attribute<'a> {
    name: u8,
    value: Wire<'a>,
    start: u32,
}

impl Attribute<'_> {
    fn offset(&self) -> Offset {
        Offset::from_u32(self.start - 2)
    }

    fn invalid_byte<const NONCE: bool>(&self) -> Option<(Offset, u8)> {
        let (relative, byte) =
            (0u32..)
                .zip(self.value.as_slice().iter().copied())
                .find(|entry| {
                    if NONCE {
                        !matches!(entry.1, 0x21..=0x2b | 0x2d..=0x7e)
                    } else {
                        !matches!(entry.1, 0x01..=0x2b | 0x2d..=0x3c | 0x3e..=0x7f)
                    }
                })?;
        Some((Offset::from_u32(self.start + relative), byte))
    }
}

struct Parser<'a> {
    tail: Option<Wire<'a>>,
    length: Length,
}

pub(super) fn server_first<'a>(
    input: Wire<'a>,
    expected: &[u8; CLIENT_NONCE_BYTES],
) -> Result<ServerFirst<'a>, Reason> {
    let mut attrs = Parser::new(input);
    let nonce = attrs.required(b'r')?;
    if let Some((offset, byte)) = nonce.invalid_byte::<true>() {
        return Err(Reason::NonceChar { offset, byte });
    }
    let salt = attrs.required(b's')?;
    let count = attrs.required(b'i')?;
    let count = count.value.try_rounds(count.start)?;
    attrs.extensions()?;
    if nonce.value.len() <= expected.len() {
        return Err(Reason::NonceLength {
            actual: nonce.value.length(),
            minimum: Length::from_u32(CLIENT_NONCE_BYTES as u32 + 1),
        });
    }
    for (relative, (actual, expected)) in (0u32..).zip(nonce.value.as_slice().iter().zip(expected))
    {
        if actual != expected {
            return Err(Reason::NonceByte {
                offset: Offset::from_u32(relative),
                actual: *actual,
                expected: *expected,
            });
        }
    }
    Ok(ServerFirst {
        input,
        nonce_end: nonce.start + nonce.value.length().get(),
        salt: salt.value,
        iterations: count,
    })
}

pub(super) fn server_final(input: Wire<'_>) -> Result<ServerFinal<'_>, Reason> {
    let mut attrs = Parser::new(input);
    let first = attrs.next()?.ok_or(Reason::MissingResult)?;
    if first.name == b'm' {
        return Err(Reason::Extension {
            offset: first.offset(),
        });
    }
    let value = first.value;
    let result = match first.name {
        b'e' => {
            if let Some((offset, byte)) = first.invalid_byte::<false>() {
                return Err(Reason::FinalValue { offset, byte });
            }
            ServerFinal::Error(parse_server_error(value.as_slice()))
        }
        b'v' => ServerFinal::Verifier(value),
        actual => return Err(Reason::FinalAttribute { actual }),
    };
    attrs.extensions()?;
    Ok(result)
}

impl<'a> Parser<'a> {
    const fn new(bytes: Wire<'a>) -> Self {
        Self {
            tail: Some(bytes),
            length: bytes.length(),
        }
    }

    fn next(&mut self) -> Result<Option<Attribute<'a>>, Reason> {
        let Some(bytes) = self.tail.take() else {
            return Ok(None);
        };
        if bytes.is_empty() {
            return Ok(None);
        }
        let start = self.length.get() - bytes.length().get();
        let (head, body) = match bytes.split_array::<2>() {
            Some(parts) if !parts.1.is_empty() => parts,
            _ => {
                return Err(Reason::AttributeTruncated {
                    offset: Offset::from_u32(start),
                    actual: bytes.length(),
                });
            }
        };
        let [name, equals] = *head;
        if !name.is_ascii_alphabetic() {
            return Err(Reason::AttributeName {
                offset: Offset::from_u32(start),
                actual: name,
            });
        }
        if equals != b'=' {
            return Err(Reason::AttributeEquals {
                offset: Offset::from_u32(start + 1),
                actual: equals,
            });
        }
        let begin = self.length.get() - body.length().get();
        let (value, tail) = match body.split_byte(b',') {
            Some((value, tail)) => (value, Some(tail)),
            None => (body, None),
        };
        if value.is_empty() {
            return Err(Reason::EmptyAttribute {
                name,
                offset: Offset::from_u32(begin),
            });
        }
        if tail.is_some_and(Wire::is_empty) {
            return Err(Reason::TrailingComma {
                offset: Offset::from_u32(self.length.get() - 1),
            });
        }
        self.tail = tail;
        Ok(Some(Attribute {
            name,
            value,
            start: begin,
        }))
    }

    fn required(&mut self, name: u8) -> Result<Attribute<'a>, Reason> {
        let attr = self
            .next()?
            .ok_or(Reason::MissingAttribute { expected: name })?;
        if attr.name == b'm' {
            return Err(Reason::Extension {
                offset: attr.offset(),
            });
        }
        if attr.name != name {
            return Err(Reason::AttributeOrder {
                actual: attr.name,
                expected: name,
            });
        }
        Ok(attr)
    }

    fn extensions(&mut self) -> Result<(), Reason> {
        let mut names = Names::default();
        while let Some(attr) = self.next()? {
            if attr.name == b'm' {
                return Err(Reason::Extension {
                    offset: attr.offset(),
                });
            }
            if is_scram_attribute(attr.name) {
                return Err(Reason::StandardExtension {
                    name: attr.name,
                    offset: attr.offset(),
                });
            }
            names.try_insert(&attr)?;
            if let Some((offset, byte)) = attr.invalid_byte::<false>() {
                return Err(Reason::ExtensionValue {
                    name: attr.name,
                    offset,
                    byte,
                });
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct Names(u64);

impl Names {
    fn try_insert(&mut self, attr: &Attribute<'_>) -> Result<(), Reason> {
        let name = attr.name;
        let index = if name.is_ascii_lowercase() {
            name - b'a'
        } else {
            name - b'A' + 26
        };
        let bit = 1u64 << index;
        if self.0 & bit != 0 {
            return Err(Reason::DuplicateAttribute {
                name,
                offset: attr.offset(),
            });
        }
        self.0 |= bit;
        Ok(())
    }
}

pub(super) struct ServerFirst<'a> {
    input: Wire<'a>,
    nonce_end: u32,
    pub(super) salt: Wire<'a>,
    pub(super) iterations: num::NonZero<u32>,
}

pub(super) struct Retained {
    bytes: Box<[u8]>,
    nonce_end: u32,
}

impl ServerFirst<'_> {
    pub(super) fn try_retain(self) -> Result<Retained, crate::Error> {
        Ok(Retained {
            bytes: Box::try_copy(self.input.as_slice()).map_err(crate::Error::StorageExhausted)?,
            nonce_end: self.nonce_end,
        })
    }
}

struct Nonce<'id> {
    end: u32,
    brand: PhantomData<fn(&'id mut ()) -> &'id mut ()>,
}

// SAFETY: parts creates these selections only for its immutable, retained input
// with its fresh invariant identity. server_first proved that r= starts the input,
// the nonce ends at nonce_end and its first CLIENT_NONCE_BYTES match the client.
unsafe impl<'id> scope::raw::Select<'id> for Nonce<'id> {
    fn bounds(self) -> Range<usize> {
        2..self.end as usize
    }
}

impl Retained {
    pub(super) fn parts(&self) -> (&[u8], &[u8], &[u8]) {
        let bytes = self.bytes.as_ref();
        scope::Owner::with(bytes, |owner| {
            let view = owner.borrow();
            let [nonce, client] = [self.nonce_end, 2 + CLIENT_NONCE_BYTES as u32].map(|end| {
                view.get(Nonce {
                    end,
                    brand: PhantomData,
                })
                .0
            });
            (bytes, nonce, client)
        })
    }
}

pub(super) enum ServerFinal<'a> {
    Error(scram::Error),
    Verifier(Wire<'a>),
}

fn parse_server_error(value: &[u8]) -> scram::Error {
    match value {
        b"invalid-encoding" => scram::Error::InvalidEncoding,
        b"extensions-not-supported" => scram::Error::ExtensionsNotSupported,
        b"invalid-proof" => scram::Error::InvalidProof,
        b"channel-bindings-dont-match" => scram::Error::ChannelBindingsDontMatch,
        b"server-does-support-channel-binding" => scram::Error::ServerDoesSupportChannelBinding,
        b"channel-binding-not-supported" => scram::Error::ChannelBindingNotSupported,
        b"unsupported-channel-binding-type" => scram::Error::UnsupportedChannelBindingType,
        b"unknown-user" => scram::Error::UnknownUser,
        b"invalid-username-encoding" => scram::Error::InvalidUsernameEncoding,
        b"no-resources" => scram::Error::NoResources,
        _ => scram::Error::Other,
    }
}

const fn is_scram_attribute(name: u8) -> bool {
    matches!(
        name,
        b'a' | b'c' | b'e' | b'i' | b'm' | b'n' | b'p' | b'r' | b's' | b'v'
    )
}

const _: () = {
    assert!(size_of::<Parser<'static>>() == 3 * size_of::<usize>());
    assert!(size_of::<Attribute<'static>>() == 3 * size_of::<usize>());
    assert!(
        size_of::<ServerFirst<'static>>() == 2 * size_of::<Wire<'static>>() + 2 * size_of::<u32>()
    );
    assert!(size_of::<Retained>() == 3 * size_of::<usize>());
};
