const MOST: usize = 32;

/// the functions that a text calls, each once, but those written `pg_catalog.x()`
pub(crate) struct Names<'a>([&'a str; MOST], usize);

impl<'a> Names<'a> {
    pub(crate) const fn of(query: &'a str) -> Self {
        use crate::{sql::Words, stmt::text::WORDS};
        let mut names = Self([""; MOST], 0);
        let mut called = Words::<false>(query).called();
        while let Some(call) = called.next(WORDS) {
            if !call.is_fixed() && !names.is_held(call.text) {
                if names.1 < MOST {
                    names.0[names.1] = call.text;
                }
                names.1 += 1;
            }
        }
        names
    }

    const fn is_held(&self, text: &str) -> bool {
        let Some(mut names) = self.all() else {
            return false;
        };
        while let [name, rest @ ..] = names {
            use o3::data::bytes::scan::Equal;
            if Equal::matches(name.as_bytes(), text.as_bytes()) {
                return true;
            }
            names = rest;
        }
        false
    }

    pub(crate) const fn is_empty(&self) -> bool {
        self.1 == 0
    }

    pub(crate) const fn all(&self) -> Option<&[&'a str]> {
        match self.0.split_at_checked(self.1) {
            Some((names, _)) => Some(names),
            None => None,
        }
    }
}
