use std::collections;

type Key = (usize, String);

pub(super) enum Capture {
    Argument(usize),
    Field(usize),
}

pub(super) struct Bound {
    pub(super) ty: Option<syn::Type>,
    pub(super) value: syn::Expr,
    pub(super) borrow: bool,
    pub(super) null: bool,
}

#[derive(Default)]
pub(crate) struct Slots {
    pub(super) list: Vec<Capture>,
    pub(super) bounds: Vec<Bound>,
    pub(super) members: collections::BTreeMap<Key, (usize, usize)>,
    evens: collections::BTreeMap<usize, usize>,
}

impl Slots {
    pub(super) fn bind(&mut self, capture: Capture) -> usize {
        self.list.push(capture);
        self.list.len() - 1
    }

    pub(super) fn field(&mut self, key: Key, bound: Bound) -> usize {
        let i = self.bounds.len();
        self.bounds.push(bound);
        let slot = self.bind(Capture::Field(i));
        self.members.insert(key, (i, slot));
        slot
    }

    pub(super) fn first(&self, mut slot: usize) -> usize {
        while let Some(first) = self.evens.get(&slot) {
            slot = *first;
        }
        slot
    }

    pub(crate) fn even(&mut self, one: usize, other: usize) {
        let (one, other) = (self.first(one), self.first(other));
        if one != other {
            self.evens.insert(one.max(other), one.min(other));
        }
    }
}
