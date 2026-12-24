/// every statement of a catalog, with its number
#[derive(Clone, Copy)]
pub struct Places<'a, T> {
    lists: &'a [&'a [T]],
    rest: &'a [T],
    at: u16,
}

impl<'a, T> Places<'a, T> {
    pub const fn new(lists: &'a [&'a [T]]) -> Self {
        Self {
            lists,
            rest: &[],
            at: 0,
        }
    }

    pub const fn next(&mut self) -> Option<crate::Place<'a, T>> {
        loop {
            if let [item, rest @ ..] = self.rest {
                let at = self.at;
                self.rest = rest;
                self.at += 1;
                return Some(crate::Place { at, item });
            }
            let [list, lists @ ..] = self.lists else {
                return None;
            };
            self.rest = list;
            self.lists = lists;
        }
    }
}
