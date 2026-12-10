use crate::{port::Disposition, protocol, reply};
use cartel_core::reply::usage;
use o3::buffer::storage::Shared;
use o3::{
    buffer::{Residency as _, resident::State, storage},
    mem::rc,
};
use protocol::{Length, Offset, Wire};

pub struct Diagnostic<O = Option<storage::raw::Tag>> {
    pub(super) payload: Shared<O>,
}

impl<O> Diagnostic<O> {
    pub fn primary(&self) -> Fields<'_, 0> {
        reply::raw::fields(self)
    }

    pub fn fields(&self) -> Fields<'_> {
        reply::raw::fields(self)
    }
}

impl<'d> Diagnostic<State<'d>> {
    pub(crate) fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            payload: self.payload.try_clone()?,
        })
    }

    pub fn try_own(self) -> Result<Diagnostic, (Self, storage::AllocError)> {
        <Shared>::try_from(self.payload)
            .map(|payload| Diagnostic { payload })
            .map_err(|cause| {
                let (payload, error) = cause.into_parts();
                (Self { payload }, error)
            })
    }
}

const _: () = {
    assert!(size_of::<Diagnostic<State<'_>>>() == size_of::<Shared<State<'_>>>());
    assert!(size_of::<Diagnostic>() == size_of::<Shared>());
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Fields<'a, const CONTEXT: usize = 1> {
    pub severity: &'a str,
    pub code: reply::Code<'a>,
    pub message: &'a str,
    pub(super) context: [reply::Context<'a>; CONTEXT],
}

impl<'a> Fields<'a> {
    pub(crate) fn try_classify(
        payload: Wire<'a>,
    ) -> Result<(reply::Scope, Disposition), protocol::Reason> {
        let mut severity = None;
        let mut code = None;
        let mut seen = 0u32;
        let mut cursor = payload;
        let length = payload.length().get();
        loop {
            let Some((kind, tail)) = cursor.split_first() else {
                return Err(protocol::Reason::DiagnosticResponseTerminator {
                    offset: Offset::from_u32(length - cursor.length().get()),
                });
            };
            if kind == 0 {
                if !tail.is_empty() {
                    return Err(protocol::Reason::DiagnosticTrailing {
                        offset: Offset::from_u32(length - tail.length().get()),
                        actual: tail.length(),
                    });
                }
                break;
            }
            let Some((value, rest)) = tail.split_byte(0) else {
                return Err(protocol::Reason::DiagnosticTerminator {
                    kind,
                    offset: Offset::from_u32(length - tail.length().get()),
                    actual: tail.length(),
                });
            };
            let value = match value.try_text() {
                Ok(value) => value,
                Err(error) => {
                    let offset = length - (tail.length().get() - error.valid.get());
                    return Err(protocol::Reason::DiagnosticUtf8 {
                        kind,
                        offset: Offset::from_u32(offset),
                        error: error.error,
                    });
                }
            };
            let bit = field_mask(kind);
            if seen & bit != 0 {
                return Err(protocol::Reason::DuplicateDiagnostic { kind });
            }
            seen |= bit;
            match kind {
                b'V' => severity = Some(value.as_str()),
                b'S' if seen & field_mask(b'V') == 0 => severity = Some(value.as_str()),
                b'C' => code = Some(value),
                kind if is_number(kind) => Wire::from(value).try_position(kind)?,
                _ => {}
            }
            cursor = rest;
        }
        let Some(severity) = severity.filter(|value| !value.is_empty()) else {
            return Err(protocol::Reason::DiagnosticSeverity);
        };
        let Some(code) = code else {
            return Err(protocol::Reason::DiagnosticSqlstateLength {
                actual: Length::from_u32(0),
            });
        };
        let code = reply::Code::try_new(code)?;
        if seen & field_mask(b'M') == 0 {
            return Err(protocol::Reason::DiagnosticMessage);
        }
        let scope = match severity {
            "ERROR" => reply::Scope::Command,
            "FATAL" | "PANIC" => reply::Scope::Connection,
            _ => reply::Scope::Unknown,
        };
        let fate = if code.is_transient() {
            Disposition::Reconnect
        } else {
            Disposition::Permanent
        };
        Ok((scope, fate))
    }

    pub const fn context(self) -> reply::Context<'a> {
        self.context[0]
    }
}

pub(super) const fn is_number(kind: u8) -> bool {
    matches!(kind, b'P' | b'p' | b'L')
}

const fn field_mask(kind: u8) -> u32 {
    1 << match kind {
        b'S' => 0,
        b'V' => 1,
        b'C' => 2,
        b'M' => 3,
        b'D' => 4,
        b'H' => 5,
        b'P' => 6,
        b'p' => 7,
        b'q' => 8,
        b'W' => 9,
        b's' => 10,
        b't' => 11,
        b'c' => 12,
        b'd' => 13,
        b'n' => 14,
        b'F' => 15,
        b'L' => 16,
        b'R' => 17,
        _ => return 0,
    }
}

impl usage::Footprint for Diagnostic<State<'_>> {
    type Amount = usage::Usage;

    fn footprint(&self) -> usage::Usage {
        usage::Usage::new(usage::Bytes::new(self.payload.resident()), 1)
    }
}
