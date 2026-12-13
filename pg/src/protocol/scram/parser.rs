use crate::protocol::{Length, Offset, Reason, Wire, scram::CLIENT_NONCE_BYTES};
use crate::scram;
use o3::buffer::bytes::bounded;
use std::num;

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

#[derive(Clone, Copy)]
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
    let end = nonce.start + nonce.value.length().get();
    let Some(first) = bounded::raw::Field::try_new(input.as_slice(), end, count) else {
        return Err(Reason::NonceLength {
            actual: nonce.value.length(),
            minimum: Length::from_u32(CLIENT_NONCE_BYTES as u32 + 1),
        });
    };
    for (relative, (actual, expected)) in (0u32..).zip(first.parts().2.iter().zip(expected)) {
        if actual != expected {
            return Err(Reason::NonceByte {
                offset: Offset::from_u32(relative),
                actual: *actual,
                expected: *expected,
            });
        }
    }
    Ok(ServerFirst {
        first,
        salt: salt.value,
    })
}

pub(super) fn server_final(input: Wire<'_>) -> Result<ServerFinal<'_>, Reason> {
    let mut attrs = Parser::new(input);
    let first = attrs.next()?.ok_or(Reason::MissingResult)?;
    let value = first.value;
    let result = match first.name {
        b'e' => {
            if let Some((offset, byte)) = first.invalid_byte::<false>() {
                return Err(Reason::FinalValue { offset, byte });
            }
            ServerFinal::Error(server_error(value.as_slice()))
        }
        b'v' => ServerFinal::Verifier(value),
        actual => return Err(Reason::FinalAttribute { actual }),
    };
    attrs.extensions()?;
    Ok(result)
}

impl<'a> Parser<'a> {
    fn new(bytes: Wire<'a>) -> Self {
        Self {
            tail: (!bytes.is_empty()).then_some(bytes),
            length: bytes.length(),
        }
    }

    fn next(&mut self) -> Result<Option<Attribute<'a>>, Reason> {
        let Some(bytes) = self.tail else {
            return Ok(None);
        };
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
        let begin = start + 2;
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
        if name == b'm' {
            return Err(Reason::Extension {
                offset: Offset::from_u32(start),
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
        if attr.name != name {
            return Err(Reason::AttributeOrder {
                actual: attr.name,
                expected: name,
            });
        }
        Ok(attr)
    }

    fn extensions(&self) -> Result<(), Reason> {
        let mut parser = *self;
        let mut names = 0u64;
        while let Some(attr) = parser.next()? {
            let name = attr.name;
            if matches!(
                name,
                b'a' | b'c' | b'e' | b'i' | b'n' | b'p' | b'r' | b's' | b'v'
            ) {
                return Err(Reason::StandardExtension {
                    name,
                    offset: attr.offset(),
                });
            }
            let bit = 1u64 << (name - b'A');
            if names & bit != 0 {
                return Err(Reason::DuplicateAttribute {
                    name,
                    offset: attr.offset(),
                });
            }
            names |= bit;
            if let Some((offset, byte)) = attr.invalid_byte::<false>() {
                return Err(Reason::ExtensionValue { name, offset, byte });
            }
        }
        Ok(())
    }
}

pub(super) struct ServerFirst<'a> {
    pub(super) first: bounded::raw::Field<&'a [u8], 2, CLIENT_NONCE_BYTES, num::NonZero<u32>>,
    pub(super) salt: Wire<'a>,
}

pub(super) enum ServerFinal<'a> {
    Error(scram::Error),
    Verifier(Wire<'a>),
}

fn server_error(value: &[u8]) -> scram::Error {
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

const _: () = {
    assert!(size_of::<Parser<'static>>() == 3 * size_of::<usize>());
    assert!(size_of::<Attribute<'static>>() == 3 * size_of::<usize>());
    assert!(
        size_of::<ServerFirst<'static>>() == 2 * size_of::<Wire<'static>>() + 2 * size_of::<u32>()
    );
    assert!(
        size_of::<bounded::raw::Field<Box<[u8]>, 2, CLIENT_NONCE_BYTES>>()
            == 3 * size_of::<usize>()
    );
};
