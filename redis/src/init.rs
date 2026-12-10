use o3::buffer::storage::Shared;
use o3::{buffer::resident, mem::rc};

use crate::protocol::parser::frame::Step;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Mismatch {
    pub expected: i64,
    pub actual: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Rejected,
    Unexpected,
}

/// The initialization step and its rejected or unexpected response.
#[derive(Debug)]
pub struct Failure<B> {
    pub step: Step,
    pub kind: Kind,
    /// The configured policy selects sharing or copying; failures keep the exact cause.
    pub frame: Result<B, rc::Error>,
}

impl<B: AsRef<[u8]>> Failure<B> {
    pub fn as_ref(&self) -> Failure<&[u8]> {
        Failure {
            step: self.step,
            kind: self.kind,
            frame: match &self.frame {
                Ok(frame) => Ok(frame.as_ref()),
                Err(error) => Err(*error),
            },
        }
    }
}

impl Failure<Shared<resident::State<'_>>> {
    pub(crate) fn observe(&self) -> Self {
        Self {
            step: self.step,
            kind: self.kind,
            frame: match &self.frame {
                Ok(frame) => frame.try_clone(),
                Err(error) => Err(*error),
            },
        }
    }
}
