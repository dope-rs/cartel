use crate::sql::{self, parse};

const KEYS: &str = "ALL ANALYSE ANALYZE AND ANY AS ASC ASYMMETRIC BETWEEN BOTH BY CASE CHECK COLLATE \
                    COLUMN CREATE CROSS DEFAULT DESC DISTINCT DO ELSE END ESCAPE EXCEPT FETCH FILTER \
                    FIRST FOR FROM FULL GRANT GROUP GROUPS HAVING ILIKE IN INNER INTERSECT INTO IS JOIN \
                    LATERAL LEADING LEFT LIKE LIMIT NATURAL NEXT NOT OFFSET ON ONLY OR ORDER OUTER \
                    OVERLAPS PLACING RANGE RETURNING RIGHT ROWS SELECT SET SIMILAR SOME SYMMETRIC \
                    TABLESAMPLE THEN TO TRAILING UNION USING VALUE VALUES WHEN WHERE WITH ZONE";

const fn is_table(mut text: &[u8]) -> bool {
    let mut depth = 1u32;
    while let Some(key) = parse::token::<false>(&mut text) {
        match key {
            b"(" => depth += 1,
            b")" => depth -= 1,
            _ => {}
        }
        if depth == 0 {
            return matches!(parse::token::<false>(&mut text), Some(word)
                    if word.eq_ignore_ascii_case(b"AS"))
                && matches!(parse::token::<false>(&mut text), Some(word)
                    if matches!(word, b"(") || parse::is_among(word, "NOT MATERIALIZED"));
        }
    }
    false
}

/// the calls in the text of a statement, one after the other
pub struct Called<'a> {
    pub(super) text: &'a str,
    pub(super) at: usize,
    pub(super) past: [(usize, &'a [u8]); 4],
    pub(super) is_write: bool,
}

impl<'a> Called<'a> {
    const fn is_place(&self, before: &[u8], name: &[u8]) -> bool {
        self.is_write
            && (before.eq_ignore_ascii_case(b"INTO")
                || before.eq_ignore_ascii_case(b"ON") && name.eq_ignore_ascii_case(b"CONFLICT")
                || before.eq_ignore_ascii_case(b"THEN") && name.eq_ignore_ascii_case(b"INSERT"))
    }

    pub const fn next(&mut self, words: &str) -> Option<sql::Call<'a>> {
        let mut rest = self.text.as_bytes().split_at(self.at).1;
        while let Some(key) = parse::token::<false>(&mut rest) {
            use crate::sql::parse::is_name;
            self.at = self.text.len() - rest.len();
            let [far, first, dot, last] = self.past;
            self.past = [first, dot, last, (self.at - key.len(), key)];
            let (end, name) = (last.0 + last.1.len(), last.1);
            if !matches!(key, b"(") || !is_name(name) || parse::is_among(name, words) {
                continue;
            }
            let (start, before, owner) = if matches!(dot.1, b".") {
                (first.0, far.1, first.1)
            } else {
                (last.0, dot.1, b"".as_slice())
            };
            let is_alias = matches!(before, b")")
                || before.eq_ignore_ascii_case(b"AS")
                || is_name(before) && !parse::is_among(before, KEYS);
            if !is_alias && !self.is_place(before, name) && !is_table(rest) {
                return Some(sql::Call {
                    text: self.text.split_at(end).0.split_at(start).1,
                    owner,
                    name,
                });
            }
        }
        self.at = self.text.len();
        None
    }
}
