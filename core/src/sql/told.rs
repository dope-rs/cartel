const ROOM: usize = 320;

/// why a statement is refused, put together when compiled
pub struct Told {
    bytes: [u8; ROOM],
    size: usize,
}

impl Told {
    const fn put(&mut self, text: &str) {
        let rest = self.bytes.split_at_mut(self.size).1;
        let place = rest.split_at_mut(text.len()).0;
        place.copy_from_slice(text.as_bytes());
        self.size += text.len();
    }

    /// what does not fit is cut from the first part, the words of an author
    pub const fn of(parts: &[&str]) -> Self {
        let mut told = Self {
            bytes: [0; ROOM],
            size: 0,
        };
        let [first, others @ ..] = parts else {
            return told;
        };
        let mut room = ROOM;
        let mut rest = others;
        while let [part, more @ ..] = rest {
            room -= part.len();
            rest = more;
        }
        let mut end = first.len();
        while end > room || !first.is_char_boundary(end) {
            end -= 1;
        }
        told.put(first.split_at(end).0);
        let mut rest = others;
        while let [part, more @ ..] = rest {
            told.put(part);
            rest = more;
        }
        told
    }

    pub const fn text(&self) -> &str {
        match str::from_utf8(self.bytes.split_at(self.size).0) {
            Ok(text) => text,
            Err(_) => "",
        }
    }

    /// a refused statement does not compile
    pub const fn check(refusal: Option<Self>) {
        if let Some(why) = refusal {
            assert!(why.size == 0, "{}", why.text());
        }
    }
}
