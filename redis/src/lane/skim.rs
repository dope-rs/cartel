use crate::{lane, wire};

/// looks for the end of a reply that comes in parts
pub(crate) struct Skim {
    open: usize,
    body: usize,
    first: Option<First>,
    searched: usize,
    is_batch: bool,
    end: End,
}

pub(crate) enum Seen {
    End(usize, First, End),
    More(usize, Skim),
    Refused(usize, First, Skim),
}

impl Seen {
    pub(crate) const fn parts(&self) -> (usize, End) {
        match self {
            Self::End(count, _, end)
            | Self::More(count, Skim { end, .. })
            | Self::Refused(count, _, Skim { end, .. }) => (*count, *end),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum End {
    Plain,
    Push,
    Status,
    Exec,
    Clean,
    Replica,
    Script,
    /// one more word comes behind a fill that has written
    Fill,
    Absent,
}

/// the head of the first item of a reply
#[derive(Clone, Copy)]
pub struct First(wire::Head);

const _: () = assert!(size_of::<First>() <= 16);

impl First {
    /// a reply of one item that lies whole, and where it ends
    pub(crate) fn whole(kind: lane::Kind, bytes: &[u8]) -> Option<(usize, Self)> {
        use crate::wire::whole;
        if let lane::Kind::End | lane::Kind::Look(_) | lane::Kind::Fill | lane::Kind::Batch(_) =
            kind
        {
            return None;
        }
        let head = whole(bytes)?;
        let width = head.width();
        let end = match head {
            wire::Head::Blob(b'$', _, size) => {
                let tail = bytes.get(width..)?.get(size..)?;
                width + size + tail.starts_with(b"\r\n").then_some(2)?
            }
            wire::Head::Line(b'+', _)
            | wire::Head::Nil(_)
            | wire::Head::Integer(..)
            | wire::Head::Double(..)
            | wire::Head::Boolean(..) => width,
            _ => return None,
        };
        Some((end, Self(head)))
    }

    pub(crate) fn reply(self, bytes: &[u8]) -> wire::Reply<'_> {
        wire::Reply::seen(self.0, bytes)
    }
}

impl Skim {
    pub(crate) const NEW: Self = Self::one(End::Plain);

    pub(crate) const fn one(end: End) -> Self {
        Self::many(1, end)
    }

    pub(crate) const fn many(open: usize, end: End) -> Self {
        Self {
            open,
            body: 0,
            first: None,
            searched: 0,
            is_batch: false,
            end,
        }
    }

    pub(crate) const fn batch(count: usize) -> Self {
        Self {
            is_batch: true,
            ..Self::many(count + 2, End::Exec)
        }
    }

    const fn refused(&mut self, head: wire::Head) -> Option<First> {
        if !self.is_batch || matches!(head, wire::Head::Line(b'+', _)) {
            return None;
        }
        self.is_batch = false;
        match (head, self.first) {
            (wire::Head::Line(b'-', _), first @ Some(First(wire::Head::Line(b'+', _))))
                if self.open != 0 =>
            {
                first
            }
            _ => None,
        }
    }

    #[cold]
    fn error(&mut self, text: &[u8]) {
        use crate::report::{NOSCRIPT, code};
        let is_first = matches!(self.first, Some(First(wire::Head::Line(..))));
        match (code(text), &self.end) {
            (b"READONLY", _) => self.end = End::Replica,
            (code, End::Script | End::Fill) if is_first && code == NOSCRIPT.as_bytes() => {
                self.end = End::Absent;
            }
            _ => {}
        }
    }

    fn last(&mut self, head: wire::Head, line: &[u8]) {
        self.end = match (&self.end, head) {
            (End::Status, wire::Head::Line(..)) if line == b"+OK\r\n" => End::Clean,
            (End::Exec, wire::Head::List(..) | wire::Head::Nil(..)) => End::Clean,
            (End::Exec, wire::Head::Line(b'-', _)) if line.starts_with(b"-EXECABORT ") => {
                End::Clean
            }
            (End::Fill, wire::Head::Integer(_, 1)) => {
                self.open = 1;
                End::Push
            }
            (End::Status | End::Exec, _) => End::Plain,
            _ => return,
        };
    }

    fn body<'l>(&mut self, rest: &'l [u8], at: usize) -> Result<Option<&'l [u8]>, wire::Broken> {
        let (chunk, tail) = rest.split_at(self.body.min(rest.len()));
        if self.body == 1 {
            if let Some(&last) = chunk.first()
                && last != b'\n'
            {
                return Err(wire::Broken(at));
            }
        } else if let Some(end) = chunk.get(self.body - 2..) {
            use crate::wire::trailer;
            trailer(end, at + self.body - 2)?;
        }
        self.body -= chunk.len();
        Ok((self.body == 0).then_some(tail))
    }

    fn item<'l>(
        &mut self,
        head: wire::Head,
        bytes: &'l [u8],
        at: usize,
    ) -> Result<&'l [u8], wire::Broken> {
        self.first.get_or_insert(First(head));
        let (line, rest) = bytes.split_at(head.width());
        if let wire::Head::Line(b'-', _) = head {
            self.error(wire::Head::letters(line));
        }
        if !matches!(head, wire::Head::Attr(..)) {
            self.open -= 1;
            if self.open == 0 {
                self.last(head, line);
            }
        }
        let count = match head {
            wire::Head::Blob(_, _, size) => {
                let whole = size.checked_add(2).ok_or(wire::Broken(at + 1))?;
                if let Some((_, [b'\r', b'\n', tail @ ..])) = rest.split_at_checked(size) {
                    return Ok(tail);
                }
                self.body = whole;
                return Ok(rest);
            }
            wire::Head::Attr(_, n) | wire::Head::List(_, _, n) => n,
            wire::Head::Map(_, n) => n.checked_mul(2).ok_or(wire::Broken(at + 1))?,
            _ => return Ok(rest),
        };
        self.open = self.open.checked_add(count).ok_or(wire::Broken(at))?;
        Ok(rest)
    }

    /// texts that lie whole one behind the other: nothing is to be kept of them but the first head
    fn blobs<'l>(&mut self, bytes: &'l [u8]) -> &'l [u8] {
        use crate::wire::blob;
        let least = usize::from(matches!(self.end, End::Status | End::Exec));
        let (mut open, mut rest) = (self.open, bytes);
        while open > least
            && let Some((text, tail)) = blob(rest)
        {
            if self.first.is_none() {
                let width = rest.len() - tail.len() - text.len() - 2;
                let head = wire::Head::Blob(b'$', width as u32, text.len());
                self.first = Some(First(head));
            }
            open -= 1;
            rest = tail;
        }
        if open != self.open {
            self.open = open;
            self.searched = 0;
        }
        rest
    }

    /// whether a word of Redis may stand here: not within a text, nor where one belongs to the answer
    pub(crate) const fn is_between(&self) -> bool {
        self.body == 0 && !matches!(self.end, End::Push)
    }

    /// goes up to the end, or to a word of Redis that stands before it
    pub(crate) fn feed(mut self, bytes: &[u8]) -> Result<Seen, wire::Broken> {
        use crate::wire::head;
        let mut rest = bytes;
        loop {
            if let (0, [b'$', b'0'..=b'9', ..]) = (self.body, rest) {
                rest = self.blobs(rest);
            }
            let at = bytes.len() - rest.len();
            if self.body != 0 {
                let Some(tail) = self.body(rest, at)? else {
                    return Ok(Seen::More(bytes.len(), self));
                };
                rest = tail;
            } else if let (0, Some(first)) = (self.open, self.first) {
                return Ok(Seen::End(at, first, self.end));
            } else if rest.first() == Some(&b'>') && !matches!(self.end, End::Push) {
                return Ok(Seen::More(at, self));
            } else {
                let Some(head) = head(rest, at, &mut self.searched)? else {
                    return Ok(Seen::More(at, self));
                };
                self.searched = 0;
                rest = self.item(head, rest, at)?;
                if let Some(first) = self.refused(head) {
                    return Ok(Seen::Refused(bytes.len() - rest.len(), first, self));
                }
            }
        }
    }
}
