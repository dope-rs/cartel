use crate::sql::{self, parse};
use o3::data::bytes::scan;

const MOST: usize = 4;

/// a write of one table, and the columns that it holds to one argument each
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Plain<'a> {
    pub table: &'a str,
    pub reach: sql::Reach,
    names: [(&'a str, u16); MOST],
    count: usize,
}

impl<'a> Plain<'a> {
    pub const fn names(&self) -> &[(&'a str, u16)] {
        self.names.split_at(self.count).0
    }
}

#[derive(Clone, Copy)]
struct Walk<'a> {
    sql: &'a str,
    from: usize,
    to: usize,
}

impl<'a> Walk<'a> {
    const fn next(&mut self) {
        use crate::sql::parse::token;
        let mut rest = self.sql.as_bytes().split_at(self.to).1;
        let size = match token::<false>(&mut rest) {
            Some(word) => word.len(),
            None => 0,
        };
        self.from = self.sql.len() - rest.len() - size;
        self.to = self.from + size;
    }

    const fn since(&self, from: usize) -> &'a str {
        self.sql.split_at(self.to).0.split_at(from).1
    }

    const fn word(&self) -> &'a [u8] {
        self.since(self.from).as_bytes()
    }

    const fn is_at(&self, words: &str) -> bool {
        parse::is_among(self.word(), words)
    }

    const fn is_name(&self) -> bool {
        use crate::sql::parse::is_name;
        let word = self.word();
        !matches!(word, [b'E' | b'e', b'\'', ..]) && is_name(word)
    }

    const fn is_end(&self) -> bool {
        matches!(self.word(), b"" | b";") || self.is_at("AND RETURNING")
    }

    const fn is_past(&self, depth: u32) -> bool {
        self.is_end() || depth != 0 && matches!(self.word(), b")")
    }

    const fn close(&mut self) {
        let mut depth = 1;
        while depth != 0 && self.from != self.to {
            self.next();
            match self.word() {
                b"(" | b"[" => depth += 1,
                b")" | b"]" => depth -= 1,
                _ => {}
            }
        }
    }

    const fn row(&mut self, sets: &str) -> sql::Reach {
        let (mut depth, mut reach) = (1, sql::Reach::One);
        while depth != 0 && self.from != self.to {
            let name = self.word();
            self.next();
            match self.word() {
                b"(" | b"[" => {
                    if parse::is_among(parse::bare(name), sets) {
                        reach = sql::Reach::Any;
                    }
                    let mut ahead = *self;
                    ahead.next();
                    if ahead.is_at("SELECT WITH VALUES TABLE") {
                        self.close();
                    } else {
                        depth += 1;
                    }
                }
                b")" | b"]" => depth -= 1,
                _ => {}
            }
        }
        reach
    }

    const fn conflict(mut self) -> sql::Reach {
        let mut changes = false;
        while !self.word().is_empty() && !self.is_at("RETURNING") {
            if self.is_at("NOTHING") || changes && self.is_at("WHERE") {
                return sql::Reach::Most;
            }
            changes |= self.is_at("SET SELECT");
            if matches!(self.word(), b"(") {
                self.close();
            }
            self.next();
        }
        sql::Reach::One
    }

    const fn value(&self) -> Option<u16> {
        let mut digits = match self.word() {
            [b'$', digits @ ..] => digits,
            [b'\'' | b'0'..=b'9', ..] => return Some(0),
            _ => return None,
        };
        let mut number = 0u16;
        while let [digit @ b'0'..=b'9', rest @ ..] = digits
            && number < 1000
        {
            number = number * 10 + (*digit - b'0') as u16;
            digits = rest;
        }
        if digits.is_empty() && number != 0 {
            Some(number)
        } else {
            None
        }
    }

    const fn column(&mut self, owner: &str) -> Option<&'a str> {
        if !self.is_name() {
            return None;
        }
        let name = self.since(self.from);
        self.next();
        if !matches!(self.word(), b".") {
            return Some(name);
        }
        self.next();
        if !scan::Equal::matches(name.as_bytes(), owner.as_bytes()) || !self.is_name() {
            return None;
        }
        let name = self.since(self.from);
        self.next();
        Some(name)
    }

    const fn equal(&mut self, owner: &str) -> Option<(&'a str, u16)> {
        let left = self.value();
        if left.is_some() {
            self.next();
            if !matches!(self.word(), b"=") {
                return None;
            }
            self.next();
        }
        let Some(name) = self.column(owner) else {
            return None;
        };
        if let Some(value) = left {
            return Some((name, value));
        }
        if !matches!(self.word(), b"=") {
            return None;
        }
        self.next();
        let Some(value) = self.value() else {
            return None;
        };
        self.next();
        Some((name, value))
    }

    const fn table(&mut self) -> (&'a str, &'a str) {
        let start = self.from;
        let mut table = ("", "");
        while self.is_name() {
            table = (self.since(start), self.since(self.from));
            self.next();
            if !matches!(self.word(), b".") {
                break;
            }
            self.next();
        }
        table
    }

    const fn after(mut self, words: &[&str]) -> Option<Self> {
        let mut words = words;
        while let [word, rest @ ..] = words {
            if !self.is_at(word) {
                return None;
            }
            self.next();
            words = rest;
        }
        Some(self)
    }

    const fn own(mut self, owner: &str, mut plain: Plain<'a>) -> Option<(Self, Plain<'a>)> {
        let from = plain.count;
        let is_row = matches!(self.word(), b"(");
        if is_row {
            self.next();
        }
        loop {
            let Some(name) = self.column(owner) else {
                return None;
            };
            let Some(more) = plain.with(name, 0) else {
                return None;
            };
            plain = more;
            if !is_row || !matches!(self.word(), b",") {
                break;
            }
            self.next();
        }
        let head: &[&str] = if is_row {
            &[")", "=", "(", "SELECT"]
        } else {
            &["=", "(", "SELECT"]
        };
        let Some(mut list) = self.after(head) else {
            return None;
        };
        self = list;
        while !self.is_at("FROM") && !matches!(self.word(), b"" | b"(" | b")") {
            self.next();
        }
        let Some(mut walk) = self.after(&["FROM"]) else {
            return None;
        };
        let (table, mut inner) = walk.table();
        if !scan::Equal::matches(table.as_bytes(), plain.table.as_bytes()) {
            return None;
        }
        let is_named = walk.is_at("AS");
        if is_named {
            walk.next();
        }
        if is_named || walk.is_name() && !walk.is_at("WHERE ORDER LIMIT OFFSET FETCH FOR") {
            inner = walk.since(walk.from);
            walk.next();
        }
        let mut at = from;
        while at < plain.count {
            if at != from {
                let Some(next) = list.after(&[","]) else {
                    return None;
                };
                list = next;
            }
            let Some(name) = list.column(inner) else {
                return None;
            };
            if !scan::Equal::matches(name.as_bytes(), plain.names[at].0.as_bytes()) {
                return None;
            }
            at += 1;
        }
        if !list.is_at("FROM") || !walk.is_at("WHERE ORDER LIMIT OFFSET FETCH FOR )") {
            return None;
        }
        let hides = scan::Equal::matches(inner.as_bytes(), owner.as_bytes());
        let mut depth = 1;
        loop {
            match walk.word() {
                b"" => return None,
                b"(" => depth += 1,
                b")" => depth -= 1,
                word if walk.is_at("UNION INTERSECT EXCEPT &")
                    || !hides
                        && parse::bare(word)
                            .eq_ignore_ascii_case(parse::bare(owner.as_bytes())) =>
                {
                    return None;
                }
                _ => {}
            }
            walk.next();
            if depth == 0 {
                return Some((walk, plain));
            }
        }
    }
}

impl<'a> Plain<'a> {
    pub const fn read(sql: &'a str, sets: &str) -> Option<Self> {
        let mut walk = Walk {
            sql,
            from: 0,
            to: 0,
        };
        walk.next();
        let plain = if walk.is_at("INSERT") {
            walk.next();
            Self::insert(&mut walk, sets)
        } else if walk.is_at("UPDATE") {
            Self::change(&mut walk)
        } else if walk.is_at("DELETE") {
            walk.next();
            Self::change(&mut walk)
        } else {
            return None;
        };
        while !walk.word().is_empty() {
            let is_row = parse::is_among(parse::bare(walk.word()), "OLD NEW");
            let is_coded = walk.is_at("U");
            let is_end = walk.is_at("RETURNING");
            walk.next();
            if is_row && matches!(walk.word(), b".")
                || is_coded && matches!(walk.word(), b"&")
                || is_end && walk.is_at("WITH")
            {
                return None;
            }
        }
        plain
    }

    const fn of(walk: &mut Walk<'a>) -> (Self, &'a str) {
        walk.next();
        if walk.is_at("ONLY") {
            walk.next();
        }
        let (table, owner) = walk.table();
        let plain = Self {
            table,
            reach: sql::Reach::Any,
            names: [("", 0); MOST],
            count: 0,
        };
        (plain, owner)
    }

    const fn insert(walk: &mut Walk<'a>, sets: &str) -> Option<Self> {
        let (mut plain, _) = Self::of(walk);
        if walk.is_at("AS") {
            walk.next();
            walk.next();
        }
        if plain.table.is_empty()
            || !matches!(walk.word(), b"(")
                && !walk.is_at("DEFAULT OVERRIDING VALUES SELECT WITH TABLE")
        {
            return None;
        }
        while !walk.word().is_empty() && !walk.is_at("SELECT WITH TABLE") {
            if walk.is_at("DEFAULT") {
                plain.reach = sql::Reach::One;
                break;
            }
            if walk.is_at("VALUES") {
                walk.next();
                let reach = walk.row(sets);
                walk.next();
                plain.reach = match reach {
                    sql::Reach::One if walk.is_at("ON") => walk.conflict(),
                    reach if walk.is_end() => reach,
                    _ => sql::Reach::Any,
                };
                break;
            }
            if matches!(walk.word(), b"(") {
                walk.close();
            }
            walk.next();
        }
        Some(plain)
    }

    const fn change(walk: &mut Walk<'a>) -> Option<Self> {
        let (mut plain, mut owner) = Self::of(walk);
        if matches!(walk.word(), b"*") {
            walk.next();
        }
        if walk.is_at("AS") {
            walk.next();
        }
        if walk.is_name() && !walk.is_at("SET USING WHERE RETURNING") {
            owner = walk.since(walk.from);
            walk.next();
        }
        if plain.table.is_empty() || !walk.is_end() && !walk.is_at("SET USING WHERE") {
            return None;
        }
        while !walk.is_at("WHERE RETURNING") && !walk.word().is_empty() {
            if walk.is_at("FROM USING") {
                return None;
            }
            if matches!(walk.word(), b"(" | b"[") {
                walk.close();
            }
            walk.next();
        }
        if walk.is_at("WHERE") {
            plain = match plain.filter(walk, owner) {
                Some(plain) => plain,
                None => Self { count: 0, ..plain },
            };
        }
        Some(plain)
    }

    const fn with(mut self, name: &'a str, value: u16) -> Option<Self> {
        if self.count == MOST {
            return None;
        }
        self.names[self.count] = (name, value);
        self.count += 1;
        Some(self)
    }

    const fn filter(mut self, walk: &mut Walk<'a>, owner: &str) -> Option<Self> {
        let mut depth = 0;
        loop {
            walk.next();
            let is_own = match walk.own(owner, self) {
                Some((ahead, plain)) if ahead.is_past(depth) => {
                    *walk = ahead;
                    self = plain;
                    true
                }
                _ => false,
            };
            if matches!(walk.word(), b"(") {
                depth += 1;
                continue;
            }
            if walk.is_at("CASE") {
                return None;
            }
            if !is_own
                && let Some((name, value)) = walk.equal(owner)
                && walk.is_past(depth)
                && let Some(plain) = self.with(name, value)
            {
                self = plain;
            }
            while !walk.is_end() {
                if walk.is_at("OR BETWEEN CASE") {
                    return None;
                }
                if depth != 0 && matches!(walk.word(), b")") {
                    depth -= 1;
                    walk.next();
                    if !walk.is_end() && !matches!(walk.word(), b")") {
                        return None;
                    }
                    continue;
                }
                if matches!(walk.word(), b"(" | b"[") {
                    walk.close();
                }
                walk.next();
            }
            if !walk.is_at("AND") {
                return if depth == 0 { Some(self) } else { None };
            }
        }
    }
}
