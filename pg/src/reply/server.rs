use crate::{port::Disposition, protocol, reply};
use cartel_core::reply::usage;
use o3::buffer::storage::{Shared, text::tagged};
use o3::{
    buffer::{Residency as _, View, resident::State, storage},
    mem::rc,
};
use protocol::{Length, Offset, Wire};
use std::{num::NonZero, ops::ControlFlow};

pub struct Diagnostic<O = Option<storage::raw::Tag>> {
    pub(super) payload: tagged::Record<Shared<O>, b'C', { reply::Code::LEN }>,
}

impl<O> Diagnostic<O> {
    pub fn primary(&self) -> Fields<'_, 0> {
        Fields::read(self.payload.cursor())
    }

    pub fn fields(&self) -> Fields<'_> {
        Fields::read(self.payload.cursor())
    }
}

impl<'d> Diagnostic<State<'d>> {
    pub(crate) fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            payload: self.payload.try_clone()?,
        })
    }

    pub fn try_own(self) -> Result<Diagnostic, (Self, storage::AllocError)> {
        match self.payload.try_own() {
            Ok(payload) => Ok(Diagnostic { payload }),
            Err((payload, error)) => Err((Self { payload }, error)),
        }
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
        let (_, scope, fate) = Self::try_parse(View::new(payload.as_slice()))?;
        Ok((scope, fate))
    }

    pub(super) fn try_parse<S: ?Sized>(
        payload: View<'a, S>,
    ) -> Result<(reply::Plan<'a, S>, reply::Scope, Disposition), protocol::Reason> {
        let mut severity = None;
        let mut seen = 0u32;
        let mut scan = tagged::Scan::new(payload);
        let end = loop {
            let (kind, value, next) = match scan.try_next().map_err(reason)? {
                tagged::Step::End(end) => break end,
                tagged::Step::Field(kind, value, next) => (kind, value, next),
            };
            let bit = field_mask(kind);
            if seen & bit != 0 {
                return Err(protocol::Reason::DuplicateDiagnostic { kind });
            }
            seen |= bit;
            match kind {
                b'V' => severity = Some(value),
                b'S' if seen & field_mask(b'V') == 0 => severity = Some(value),
                kind if is_number(kind) => Wire::try_position(value, kind)?,
                _ => {}
            }
            scan = next;
        };
        let Some(severity) = severity.filter(|value| !value.is_empty()) else {
            return Err(protocol::Reason::DiagnosticSeverity);
        };
        let (code, plan) = reply::Code::try_bind(end)?;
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
        Ok((plan, scope, fate))
    }

    pub const fn context(self) -> reply::Context<'a> {
        self.context[0]
    }
}

fn reason(error: tagged::Error) -> protocol::Reason {
    match error {
        tagged::Error::Missing(offset) => protocol::Reason::DiagnosticResponseTerminator {
            offset: Offset::from_u32(offset as u32),
        },
        tagged::Error::Trailing { offset, actual } => protocol::Reason::DiagnosticTrailing {
            offset: Offset::from_u32(offset as u32),
            actual: Length::from_u32(actual as u32),
        },
        tagged::Error::Terminator {
            kind,
            offset,
            actual,
        } => protocol::Reason::DiagnosticTerminator {
            kind,
            offset: Offset::from_u32(offset as u32),
            actual: Length::from_u32(actual as u32),
        },
        tagged::Error::Utf8 {
            kind,
            offset,
            error,
        } => protocol::Reason::DiagnosticUtf8 {
            kind,
            offset: Offset::from_u32(offset as u32),
            error: protocol::Utf8::from_error(error),
        },
        tagged::Error::Duplicate(kind) => protocol::Reason::DuplicateDiagnostic { kind },
    }
}

impl<'a, const CONTEXT: usize> Fields<'a, CONTEXT> {
    pub(crate) fn read(mut cursor: tagged::Cursor<'a, b'C', { reply::Code::LEN }>) -> Self {
        let mut context = [reply::Context::default(); CONTEXT];
        let mut severity = "";
        let mut standard = None;
        let mut code = "";
        let mut message = "";
        let mut needed = 3;
        while let Some(field) = cursor.split() {
            let kind = field.kind();
            if CONTEXT != 0 && is_number(kind) {
                let ctx = &mut context[0];
                let dst = match kind {
                    b'P' => &mut ctx.position,
                    b'p' => &mut ctx.inner_position,
                    _ => &mut ctx.origin.line,
                };
                let mut digits = field.bytes();
                let mut parsed = 0u32;
                cursor = loop {
                    match digits.take() {
                        ControlFlow::Break(tail) => break tail,
                        ControlFlow::Continue((byte, rest)) => {
                            parsed = parsed * 10 + u32::from(byte - b'0');
                            digits = rest;
                        }
                    }
                };
                *dst = NonZero::new(parsed);
                continue;
            }
            let (value, tail) = field.text();
            cursor = tail;
            match kind {
                b'C' => code = value,
                b'V' => standard = Some(value),
                b'M' => message = value,
                b'S' => {
                    severity = value;
                    continue;
                }
                kind => {
                    if let Some(ctx) = context.first_mut() {
                        let value = Some(value);
                        match kind {
                            b'D' => ctx.detail = value,
                            b'H' => ctx.hint = value,
                            b'q' => ctx.inner_query = value,
                            b'W' => ctx.location = value,
                            b's' => ctx.origin.schema = value,
                            b't' => ctx.origin.table = value,
                            b'c' => ctx.origin.column = value,
                            b'd' => ctx.origin.data_type = value,
                            b'n' => ctx.origin.constraint = value,
                            b'F' => ctx.origin.file = value,
                            b'R' => ctx.origin.routine = value,
                            _ => {}
                        }
                    }
                    continue;
                }
            }
            if CONTEXT == 0 {
                needed -= 1;
                if needed == 0 {
                    break;
                }
            }
        }
        Self {
            severity: standard.unwrap_or(severity),
            code: reply::Code::from_valid(code),
            message,
            context,
        }
    }
}

const fn is_number(kind: u8) -> bool {
    matches!(kind, b'P' | b'p' | b'L')
}

const fn field_mask(kind: u8) -> u32 {
    1 << match kind {
        b'S' => 0,
        b'V' => 1,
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
