use crate::sql::{self, parse};

/// the text of a statement word by word, `LITE` as SQLite reads it
#[derive(Clone, Copy)]
pub struct Words<'a, const LITE: bool>(pub &'a str);

/// the arguments that begin here end in `, true)`
const fn ends(mut text: &[u8]) -> bool {
    let mut depth = 0u32;
    let mut prev: &[u8] = b"";
    let mut last: &[u8] = b"";
    while let Some(key) = parse::token::<false>(&mut text) {
        match key {
            b"(" => depth += 1,
            b")" if depth == 0 => {
                return last.eq_ignore_ascii_case(b"TRUE") && matches!(prev, b"," | b">");
            }
            b")" => depth -= 1,
            _ => {}
        }
        prev = last;
        last = key;
    }
    false
}

impl<'a, const LITE: bool> Words<'a, LITE> {
    pub const fn verb(self) -> sql::Verb<'a, LITE> {
        let mut rest = self.0.as_bytes();
        let first = loop {
            match parse::token::<LITE>(&mut rest) {
                Some(b";" | b"(") => {}
                Some(key) => break key,
                None => break b"",
            }
        };
        let mut main = first;
        if first.eq_ignore_ascii_case(b"WITH") {
            let (mut tail, mut depth) = (rest, 0);
            main = b"";
            while main.is_empty()
                && let Some(key) = parse::token::<LITE>(&mut tail)
            {
                match key {
                    b"(" => depth += 1,
                    b")" if depth > 0 => depth -= 1,
                    _ if depth == 0
                        && (parse::is_dml(key) || parse::is_among(key, "SELECT REPLACE")) =>
                    {
                        main = key;
                    }
                    _ => {}
                }
            }
        }
        sql::Verb { first, rest, main }
    }

    pub const fn has_pair(self, first: &str, second: &str) -> bool {
        let mut text = self.0.as_bytes();
        let mut prev: &[u8] = b"";
        while let Some(key) = parse::token::<LITE>(&mut text) {
            if parse::is_among(prev, first) && parse::is_among(key, second) {
                return true;
            }
            prev = key;
        }
        false
    }

    pub const fn has_call(self, names: &str) -> bool {
        let mut text = self.0.as_bytes();
        let mut prev: &[u8] = b"";
        while let Some(key) = parse::token::<LITE>(&mut text) {
            if matches!(key, b"(") && parse::is_among(parse::bare(prev), names) {
                return true;
            }
            prev = key;
        }
        false
    }

    pub const fn is_many(self) -> bool {
        if self.verb().is_among("CREATE") {
            return false;
        }
        let mut text = self.0.as_bytes();
        let mut is_over = false;
        while let Some(key) = parse::token::<LITE>(&mut text) {
            if matches!(key, b";") {
                is_over = true;
            } else if is_over {
                return true;
            }
        }
        false
    }

    pub const fn args(self) -> usize {
        let mut text = self.0.as_bytes();
        let mut prev: &[u8] = b"";
        let mut most = 0;
        while let Some(key) = parse::token::<LITE>(&mut text) {
            let digits = match (prev, key) {
                (_, [b'$', digits @ ..]) => digits,
                (b"?", digits) if LITE => digits,
                _ => b"",
            };
            let mut rest = digits;
            let mut number = 0usize;
            while let [digit @ b'0'..=b'9', tail @ ..] = rest {
                number = number
                    .saturating_mul(10)
                    .saturating_add((*digit - b'0') as usize);
                rest = tail;
            }
            if number > most {
                most = number;
            }
            prev = key;
        }
        most
    }

    pub const fn is_optional(self) -> bool {
        let mut text = self.0.as_bytes();
        let mut prev: &[u8] = b"";
        let mut conflict = false;
        while let Some(key) = parse::token::<LITE>(&mut text) {
            if prev.eq_ignore_ascii_case(b"ON") && key.eq_ignore_ascii_case(b"CONFLICT") {
                conflict = true;
            } else if conflict && prev.eq_ignore_ascii_case(b"DO") {
                if key.eq_ignore_ascii_case(b"NOTHING") {
                    return true;
                }
                conflict = false;
            }
            prev = key;
        }
        false
    }
}

impl<'a> Words<'a, false> {
    pub const fn has_any(self, words: &str) -> bool {
        let mut text = self.0.as_bytes();
        while let Some(key) = parse::token::<false>(&mut text) {
            if parse::is_among(key, words) {
                return true;
            }
        }
        false
    }

    pub const fn called(self) -> sql::Called<'a> {
        sql::Called {
            text: self.0,
            at: 0,
            past: [(0, b""); 4],
            is_write: self.verb().is_write(),
        }
    }

    pub const fn is_locked(self) -> bool {
        let mut text = self.0.as_bytes();
        let mut prev: &[u8] = b"";
        let mut depth = 0u32;
        while let Some(key) = parse::token::<false>(&mut text) {
            match key {
                b"(" => depth += 1,
                b")" => depth = depth.saturating_sub(1),
                _ if depth == 0
                    && prev.eq_ignore_ascii_case(b"FOR")
                    && parse::is_among(key, "UPDATE SHARE NO KEY") =>
                {
                    return self.verb().is_query();
                }
                _ => {}
            }
            prev = key;
        }
        false
    }

    pub const fn is_nested(self) -> bool {
        let mut text = self.0.as_bytes();
        let mut prev: &[u8] = b"";
        while let Some(key) = parse::token::<false>(&mut text) {
            if matches!(prev, b"(") && parse::is_dml(key) {
                return true;
            }
            prev = key;
        }
        false
    }

    /// each `set_config(name, value, is_local)` in it says `true`
    pub const fn is_local(self) -> bool {
        let mut text = self.0.as_bytes();
        let mut prev: &[u8] = b"";
        while let Some(key) = parse::token::<false>(&mut text) {
            if matches!(key, b"(")
                && parse::is_among(parse::bare(prev), "set_config")
                && !ends(text)
            {
                return false;
            }
            prev = key;
        }
        true
    }
}

impl Words<'_, true> {
    pub const fn slots<const N: usize>(sql: &[u8; N]) -> [u8; N] {
        let mut text = sql.as_slice();
        let mut out = *sql;
        while let Some(key) = parse::token::<true>(&mut text) {
            if matches!(key, [b'$', b'0'..=b'9', ..]) {
                out[N - text.len() - key.len()] = b'?';
            }
        }
        out
    }
}
