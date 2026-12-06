use crate::{
    protocol,
    reply::{self, context, owned},
};
use cartel_core::reply::usage;
use o3::buffer::storage::Shared;
use o3::{
    buffer::{Residency as _, resident, storage},
    mem::rc,
};
use protocol::{Length, Offset, Wire};
use std::mem;

pub struct Diagnostic<'d> {
    pub(crate) payload: Shared<resident::State<'d>>,
}

impl<'d> Diagnostic<'d> {
    pub(crate) fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            payload: self.payload.try_clone()?,
        })
    }

    pub(crate) fn kind<const ID: u8>(&self) -> reply::Kind<'_, 'd, ID> {
        // SAFETY: the diagnostic owns the unchanged, admitted payload.
        reply::Kind::Server(unsafe { reply::raw::primary(self.payload.as_ref(), None) })
    }

    pub fn fields(&self) -> Fields<'_> {
        reply::raw::diagnostic(self)
    }

    pub fn try_own(self) -> Result<owned::Server, (Self, storage::AllocError)> {
        let Self { payload } = self;
        match payload.try_owned() {
            Ok(payload) => Ok(owned::Server::new(payload)),
            Err(payload) => match storage::Shared::try_copy(payload.as_ref()) {
                Ok(payload) => Ok(owned::Server::new(payload)),
                Err(error) => Err((Self { payload }, error)),
            },
        }
    }
}

const _: () =
    assert!(mem::size_of::<Diagnostic<'_>>() == mem::size_of::<Shared<resident::State<'_>>>());

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Fields<'a, C = reply::Context<'a>> {
    pub(super) severity: &'a str,
    pub(super) code: reply::Code<'a>,
    pub(super) message: &'a str,
    pub(super) context: C,
}

impl<'a> Fields<'a> {
    pub fn from_owned(server: &'a owned::Server) -> Self {
        reply::raw::owned(server)
    }

    pub(crate) fn try_classify(
        payload: Wire<'a>,
    ) -> Result<(reply::Scope, crate::port::Disposition), protocol::Reason> {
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
            if let Some(field) = Field::new(kind) {
                let mask = field.mask();
                if seen & mask != 0 {
                    return Err(protocol::Reason::DuplicateDiagnostic { kind });
                }
                seen |= mask;
                if field == Field::NonlocalizedSeverity
                    || field == Field::Severity && seen & Field::NonlocalizedSeverity.mask() == 0
                {
                    severity = Some(value.as_str());
                } else {
                    match field {
                        Field::Code => code = Some(value),
                        Field::Position | Field::InnerPosition | Field::Line => {
                            context::try_number(kind, value)?;
                        }
                        _ => {}
                    }
                }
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
        if seen & Field::Message.mask() == 0 {
            return Err(protocol::Reason::DiagnosticMessage);
        }
        let scope = match severity {
            "ERROR" => reply::Scope::Command,
            "FATAL" | "PANIC" => reply::Scope::Connection,
            _ => reply::Scope::Unknown,
        };
        Ok((scope, code.disposition()))
    }

    pub const fn context(self) -> reply::Context<'a> {
        self.context
    }
}

impl<'a, C: Copy> Fields<'a, C> {
    pub const fn severity(self) -> &'a str {
        self.severity
    }

    pub const fn code(self) -> reply::Code<'a> {
        self.code
    }

    pub const fn message(self) -> &'a str {
        self.message
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Field {
    Severity,
    NonlocalizedSeverity,
    Code,
    Message,
    Detail,
    Hint,
    Position,
    InnerPosition,
    InnerQuery,
    Location,
    Schema,
    Table,
    Column,
    DataType,
    Constraint,
    File,
    Line,
    Routine,
}

impl Field {
    pub(super) fn new(kind: u8) -> Option<Self> {
        Some(match kind {
            b'S' => Self::Severity,
            b'V' => Self::NonlocalizedSeverity,
            b'C' => Self::Code,
            b'M' => Self::Message,
            b'D' => Self::Detail,
            b'H' => Self::Hint,
            b'P' => Self::Position,
            b'p' => Self::InnerPosition,
            b'q' => Self::InnerQuery,
            b'W' => Self::Location,
            b's' => Self::Schema,
            b't' => Self::Table,
            b'c' => Self::Column,
            b'd' => Self::DataType,
            b'n' => Self::Constraint,
            b'F' => Self::File,
            b'L' => Self::Line,
            b'R' => Self::Routine,
            _ => return None,
        })
    }

    const fn mask(self) -> u32 {
        1 << self as u32
    }
}

impl usage::Footprint for Diagnostic<'_> {
    type Amount = usage::Usage;

    fn footprint(&self) -> usage::Usage {
        usage::Usage::new(usage::Bytes::new(self.payload.resident()), 1)
    }
}
