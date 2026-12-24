use crate::lane;
use dope_manifold::desk;

#[derive(Clone, Copy)]
pub(super) enum To {
    Order,
    Report(u32),
    Rows,
    Nobody,
}

#[derive(Clone, Copy)]
pub(super) struct Part {
    pub(super) to: To,
    pub(super) left: usize,
}

pub(super) struct Land {
    pub(super) seen: usize,
    pub(super) rows: usize,
    pub(super) part: Option<Part>,
    /// the rows of a write that are read before its Sync
    pub(super) kept: Vec<u8>,
}

impl Land {
    pub(super) const NEW: Self = Self {
        seen: 0,
        rows: 0,
        part: None,
        kept: Vec::new(),
    };

    /// all whole rows from here on, of which the first has `size` bytes; then what follows them
    pub(super) fn rows(
        &mut self,
        bytes: &[u8],
        size: usize,
    ) -> Result<Option<(u8, usize)>, crate::Error> {
        let (mut rest, mut rows) = (&bytes[self.seen..], self.rows);
        let mut next = Some((b'D', size));
        while let Some((b'D', size)) = next
            && let Some(tail) = rest.get(size..)
        {
            use crate::wire::head;
            rows += 1;
            rest = tail;
            next = head(rest)?;
        }
        self.rows = rows;
        self.seen = bytes.len() - rest.len();
        Ok(next)
    }

    #[cold]
    pub(super) fn keep<'d, S: crate::Catalog>(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        tag: &mut Option<desk::Tag<'d, lane::Pg<S>>>,
        bytes: &[u8],
    ) {
        if self.kept.len() + bytes.len() <= lane::Pg::<S>::WRITTEN as usize {
            if tag.is_some() {
                self.kept.extend_from_slice(bytes);
            }
        } else if let Some(tag) = tag.take() {
            use dope_manifold::desk::Miss;
            self.kept = Vec::new();
            tag.fail(desk, Miss::Long.into());
        }
    }
}
