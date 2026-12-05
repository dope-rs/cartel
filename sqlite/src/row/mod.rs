mod class;
mod kind;
pub mod raw;

pub use class::Class;
pub use kind::Kind;

enum Presence {
    Null,
    Value,
}

/// Exclusive retained-result backing issued by one connection.
pub struct Arena<'rows> {
    storage: &'rows mut crate::runtime::raw::Span,
}

impl<'rows> Arena<'rows> {
    pub(crate) fn new(storage: &'rows mut crate::runtime::raw::Span) -> Self {
        Self { storage }
    }

    pub fn reborrow(&mut self) -> Arena<'_> {
        Arena {
            storage: self.storage,
        }
    }
}
