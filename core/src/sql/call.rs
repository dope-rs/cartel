use crate::sql::parse;

const fn is_held(known: &str, name: &[u8]) -> bool {
    let is_exact = matches!(name, [b'"', ..]);
    let name = parse::bare(name);
    let mut rest = known.as_bytes();
    while !rest.is_empty() {
        let mut start = rest.len() / 2;
        while start > 0 && rest[start - 1] != b'\n' {
            start -= 1;
        }
        let (left, tail) = rest.split_at(start);
        let mut at = 0;
        loop {
            let mut letter = if at < name.len() { name[at] } else { b'\n' };
            if !is_exact {
                letter = letter.to_ascii_lowercase();
            }
            if letter != tail[at] {
                rest = if letter < tail[at] {
                    left
                } else {
                    while tail[at] != b'\n' {
                        at += 1;
                    }
                    tail.split_at(at + 1).1
                };
                break;
            }
            if letter == b'\n' {
                return true;
            }
            at += 1;
        }
    }
    false
}

/// one call of a function in the text of a statement
#[derive(Clone, Copy)]
pub struct Call<'a> {
    pub text: &'a str,
    pub(super) owner: &'a [u8],
    pub(super) name: &'a [u8],
}

impl Call<'_> {
    pub const fn is_fixed(&self) -> bool {
        parse::bare(self.owner).eq_ignore_ascii_case(b"pg_catalog")
    }

    pub const fn is_known(&self, known: &str) -> bool {
        (self.owner.is_empty() || self.is_fixed()) && is_held(known, self.name)
    }
}
