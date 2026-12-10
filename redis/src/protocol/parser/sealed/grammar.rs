use crate::{
    protocol::{
        self, Failure, Line, Sideband,
        parser::{
            Node, Parser, Span, limit,
            state::Mode,
            storage::{self, sealed::Tag},
        },
    },
    value::reply::Invalid,
};
use std::{num::NonZero, str};

pub(super) enum Packet {
    Partial,
    PushStart,
    Complete(NonZero<u32>, Option<Node<()>>, NonZero<u32>),
    Rejected(Failure, NonZero<u32>),
}

pub(super) fn read(
    parser: &mut Parser<'_, '_>,
    sideband: &mut Sideband,
    bytes: &[u8],
    byte_max: limit::Bound<limit::Frame>,
    node_max: limit::Bound<limit::Value>,
) -> Result<Packet, storage::Error> {
    let (grammar, builder) = (&mut parser.state, &mut parser.builder);
    let capacity = |cause| (Failure::FrameCapacity(cause), byte_max.consumed());
    let (failure, count) = 'parse: loop {
        let (end, slot, value) = match grammar.mode {
            mode @ (Mode::Start | Mode::Marker(..)) => {
                let (end, slot, marker) = if let Mode::Marker(cursor, used) = mode {
                    let end = match byte_max.next(cursor.count().get().into()) {
                        Ok(end) => end,
                        Err(cause) => break capacity(cause),
                    };
                    let Some(&marker) = bytes.get(cursor.get()) else {
                        return Ok(Packet::Partial);
                    };
                    match node_max.position(used.get().into()) {
                        Ok(slot) => (end, slot, marker),
                        Err(cause) => break (Failure::ValueCapacity(cause), end.count()),
                    }
                } else if let Some(&marker) = bytes.first() {
                    (limit::End::FIRST, NonZero::<u32>::MIN, marker)
                } else {
                    return Ok(Packet::Partial);
                };
                let kind = match marker {
                    b'+' => Line::Status,
                    b'-' => Line::Server,
                    b':' => Line::Integer,
                    b'$' => Line::Bulk,
                    b'*' => Line::Array,
                    b'_' => Line::Null,
                    b'#' => Line::Boolean,
                    b',' => Line::Double,
                    b'(' => Line::BigNumber,
                    b'!' => Line::BlobError,
                    b'=' => Line::Verbatim,
                    b'%' => Line::Map,
                    b'~' => Line::Set,
                    b'|' => Line::Attribute,
                    b'>' if slot == NonZero::<u32>::MIN => Line::Push,
                    actual => {
                        let cause = protocol::Error::Marker {
                            offset: end.count().get() - 1,
                            actual,
                        };
                        break (Failure::Invalid(cause), end.count());
                    }
                };
                grammar.mode = Mode::Line(limit::Line::new(kind, end, slot));
                if slot == NonZero::<u32>::MIN {
                    match kind {
                        Line::Push => return Ok(Packet::PushStart),
                        Line::Attribute => *sideband = Sideband::Ignore,
                        _ => {}
                    }
                }
                continue;
            }
            Mode::Group(end, _, _, tag, len) => {
                builder.try_root::<true>(tag, len)?;
                grammar.mode = Mode::Marker(end, NonZero::<u32>::MIN);
                continue;
            }
            Mode::Line(ref mut line) => 'line: {
                let kind = line.kind;
                let start = line.start;
                let slot = line.slot;
                let begin = start.get();
                let Some(input) = bytes.get(begin..) else {
                    return Ok(Packet::Partial);
                };
                let len = 'complete: {
                    let pending = 'partial: {
                        if kind.is_raw() {
                            let mut tail =
                                input.get(line.scan..).unwrap_or_default().iter().copied();
                            let Some(marker) = tail.find(|byte| matches!(byte, b'\r' | b'\n'))
                            else {
                                break 'partial input.len();
                            };
                            let at = input.len() - tail.len() - 1;
                            let (at, expected, actual) = match marker {
                                b'\r' => match tail.next() {
                                    Some(b'\n') => break 'complete at,
                                    None => break 'partial at,
                                    Some(actual) => (at + 1, b'\n', actual),
                                },
                                actual => (at, b'\r', actual),
                            };
                            let end = match byte_max.next((begin + at) as u64) {
                                Ok(end) => end,
                                Err(cause) => break 'parse capacity(cause),
                            };
                            let error = protocol::Error::Terminator {
                                offset: end.count().get() - 1,
                                expected,
                                actual,
                            };
                            break 'parse (Failure::Invalid(error), end.count());
                        }
                        let signed = matches!(kind, Line::Integer);
                        let scan = grammar.number.read(input, line.scan, signed, signed);
                        if let Some(at) = input
                            .get(scan..)
                            .and_then(|rest| rest.windows(2).position(|pair| pair == b"\r\n"))
                        {
                            break 'complete scan + at;
                        }
                        input.len().saturating_sub(1).max(scan)
                    };
                    if let Err(cause) = byte_max.next(bytes.len() as u64) {
                        break 'parse capacity(cause);
                    }
                    line.scan = pending;
                    return Ok(Packet::Partial);
                };
                let Some(bytes) = input.get(..len) else {
                    return Ok(Packet::Partial);
                };
                let body = match byte_max.line(start, bytes) {
                    Ok(body) => body,
                    Err(cause) => break 'parse capacity(cause),
                };
                let end = body.end();
                let (tag, declared) = 'group: {
                    let value = {
                        let retained = &mut builder.retained;
                        let (tag, bits) = match kind {
                            Line::Status if bytes == b"OK" => (Tag::Ok, 0),
                            Line::Status => (Tag::Status, Span::terminated(body, retained).0),
                            Line::Server => (Tag::Error, Span::terminated(body, retained).0),
                            Line::Null if bytes.is_empty() => (Tag::Nil, Span::NIL),
                            Line::Boolean if bytes == b"t" => (Tag::Boolean, 1),
                            Line::Boolean if bytes == b"f" => (Tag::Boolean, 0),
                            Line::Null | Line::Boolean => {
                                break 'parse (scalar(kind, body.start()), end.count());
                            }
                            Line::Double => {
                                let Some(value) = str::from_utf8(bytes)
                                    .ok()
                                    .and_then(|text| text.parse::<f64>().ok())
                                else {
                                    break 'parse (scalar(kind, body.start()), end.count());
                                };
                                (Tag::Double, value.to_bits())
                            }
                            Line::BigNumber => {
                                let digits = match bytes {
                                    [b'+' | b'-', digits @ ..] => digits,
                                    _ => bytes,
                                };
                                if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
                                    break 'parse (scalar(kind, body.start()), end.count());
                                }
                                (Tag::BigNumber, Span::terminated(body, retained).0)
                            }
                            _ => {
                                let count = match grammar.number.finish(bytes) {
                                    Ok(value) => value,
                                    Err(cause) => {
                                        break 'parse (number(kind, body, cause), end.count());
                                    }
                                };
                                match (kind, count) {
                                    (Line::Integer, value) => (Tag::Integer, value as u64),
                                    (Line::Bulk | Line::Array, -1) => (Tag::Nil, Span::NIL),
                                    (_, actual) if actual < 0 => {
                                        let cause = protocol::Error::Length {
                                            line: kind,
                                            actual: actual as i64,
                                        };
                                        break 'parse (Failure::Invalid(cause), end.count());
                                    }
                                    (Line::Bulk | Line::BlobError | Line::Verbatim, count) => {
                                        let body = match byte_max.body(end, count as u64) {
                                            Ok(body) => body,
                                            Err(cause) => {
                                                break 'parse (
                                                    Failure::FrameCapacity(cause),
                                                    end.count(),
                                                );
                                            }
                                        };
                                        grammar.mode = Mode::Bulk { body, slot, kind };
                                        continue 'parse;
                                    }
                                    (_, count) => {
                                        let count = count as u128;
                                        let (tag, children) = match kind {
                                            Line::Array => (Tag::Array, count),
                                            Line::Set => (Tag::Set, count),
                                            Line::Map => (Tag::Map, count * 2),
                                            Line::Attribute => (
                                                Tag::Attribute,
                                                count * 2 + u128::from(slot != NonZero::<u32>::MIN),
                                            ),
                                            Line::Push if count > 0 => (Tag::Array, count),
                                            _ => {
                                                break 'parse (
                                                    scalar(kind, body.start()),
                                                    end.count(),
                                                );
                                            }
                                        };
                                        match node_max.array(slot, children) {
                                            Err(cause) => {
                                                break 'parse (
                                                    Failure::ValueCapacity(cause),
                                                    end.count(),
                                                );
                                            }
                                            Ok(None) => (tag, 0),
                                            Ok(Some(declared)) => {
                                                break 'group (tag, declared);
                                            }
                                        }
                                    }
                                }
                            }
                        };
                        Node::atom(tag, bits)
                    };
                    break 'line (end, slot, Some(value));
                };
                let Some(vacant) = grammar.left.vacancy() else {
                    let cause = protocol::Error::Depth {
                        actual: limit::OVER_DEPTH,
                        maximum: limit::DEPTH,
                        declared,
                    };
                    break 'parse (Failure::Invalid(cause), end.count());
                };
                let root = slot == NonZero::<u32>::MIN;
                let admitted = if *sideband == Sideband::Ignore {
                    Ok(())
                } else if root {
                    builder.try_root::<false>(tag, declared)
                } else {
                    builder.try_append(Node::group(tag, declared.get()))?;
                    Ok(())
                };
                vacant.insert(declared);
                if let Err(cause) = admitted {
                    grammar.mode = Mode::Group(end, start, kind, tag, declared);
                    return Err(cause);
                }
                grammar.mode = Mode::Marker(end, slot);
                continue 'parse;
            }
            Mode::Bulk { body, slot, kind } => {
                let end = body.end();
                let prefix = match payload(body, bytes) {
                    Ok(Some(prefix)) => prefix,
                    Ok(None) => return Ok(Packet::Partial),
                    Err(cause) => break (Failure::Invalid(cause), end.count()),
                };
                if matches!(kind, Line::Verbatim)
                    && prefix.get(body.start() as usize + 3) != Some(&b':')
                {
                    break (scalar(kind, body.start()), end.count());
                }
                let span = Span::terminated(body, &mut builder.retained);
                let tag = match kind {
                    Line::BlobError => Tag::Error,
                    Line::Verbatim => Tag::Verbatim,
                    _ => Tag::Bulk,
                };
                (end, slot, Some(Node::atom(tag, span.0)))
            }
        };
        if let Some(value) = value {
            if slot == NonZero::<u32>::MIN {
                return Ok(Packet::Complete(end.count(), Some(value), slot));
            }
            if *sideband != Sideband::Ignore {
                builder.try_append(value)?;
            }
        }
        loop {
            let Some(left) = grammar.left.last_mut() else {
                return Ok(Packet::Complete(end.count(), builder.root.take(), slot));
            };
            if let Some(next) = NonZero::<u32>::new(left.get() - 1) {
                *left = next;
                grammar.mode = Mode::Marker(end, slot);
                break;
            }
            grammar.left.pop();
        }
    };
    Ok(Packet::Rejected(failure, count))
}

/// The matching admitted body bounds this line and its end within u32.
/// Every relative offset comes from these bytes and is at most their length.
fn number(line: Line, body: limit::Body, cause: Invalid) -> Failure {
    let at = |offset: usize| body.start().wrapping_add(offset as u32);
    let cause = match cause {
        Invalid::Empty => protocol::Number::Empty { offset: at(0) },
        Invalid::Missing { offset } => protocol::Number::Missing { offset: at(offset) },
        Invalid::Byte { offset, actual } => protocol::Number::Byte {
            offset: at(offset),
            actual,
        },
        Invalid::Overflow { offset } => protocol::Number::Overflow { offset: at(offset) },
    };
    Failure::Invalid(protocol::Error::Number { line, cause })
}

fn scalar(line: Line, offset: u32) -> Failure {
    Failure::Invalid(protocol::Error::Scalar { line, offset })
}

fn payload(body: limit::Body, bytes: &[u8]) -> Result<Option<&[u8]>, protocol::Error> {
    let Some(prefix) = bytes.get(..body.end().get()) else {
        return Ok(None);
    };
    let suffix = prefix.as_ptr_range().end.cast::<[u8; 2]>();
    // SAFETY: Body admits both terminator bytes inside this exact prefix.
    let [cr, lf] = unsafe { suffix.sub(1).read() };
    if cr == b'\r' && lf == b'\n' {
        return Ok(Some(prefix));
    }
    let offset = body.stop();
    let (offset, expected, actual) = if cr != b'\r' {
        (offset, b'\r', cr)
    } else {
        (offset + 1, b'\n', lf)
    };
    Err(protocol::Error::Terminator {
        offset,
        expected,
        actual,
    })
}
