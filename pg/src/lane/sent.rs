use crate::lane;
use dope_manifold::desk;

pub(super) enum Stage {
    Asked,
    Bound,
    Done(u64),
    Unread(Box<crate::Error>),
    Failed,
}

pub(super) struct Sent<'d, S: crate::Catalog> {
    pub(super) tag: Option<desk::Tag<'d, lane::Pg<S>>>,
    pub(super) ask: lane::Ask,
    pub(super) sync: bool,
}

impl<'d, S: crate::Catalog> Sent<'d, S> {
    pub(super) const fn own(what: lane::What, depth: u8) -> Self {
        const { assert!(size_of::<Option<Self>>() == 16) }
        Self {
            tag: None,
            ask: lane::Ask::new(what, depth),
            sync: matches!(what, lane::What::Back),
        }
    }

    pub(super) fn count(&self, text: &[u8], rows: usize) -> Result<u64, crate::Error> {
        use crate::{lane::pg::Gives, wire::count};
        match self.ask.gives {
            Gives::Count => count(text),
            Gives::One | Gives::Rows => Ok(rows as u64),
        }
    }
}
