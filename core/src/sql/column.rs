use crate::sql;

/// the columns that a type reads, as a tree
#[derive(Clone, Copy, Debug)]
pub enum Column<L: 'static> {
    Value {
        leaf: L,
        null: bool,
    },
    Group {
        items: &'static [Column<L>],
        null: bool,
    },
}

impl<L: Copy> Column<L> {
    pub const NONE: Self = Self::Group {
        items: &[],
        null: false,
    };

    pub const fn optional(self) -> Self {
        match self {
            Self::Value { leaf, .. } => Self::Value { leaf, null: true },
            Self::Group { items, .. } => Self::Group { items, null: true },
        }
    }

    pub const fn count(&self) -> usize {
        match self {
            Self::Value { .. } => 1,
            Self::Group { items, .. } => {
                let mut rest = *items;
                let mut total = 0;
                while let [item, tail @ ..] = rest {
                    total += item.count();
                    rest = tail;
                }
                total
            }
        }
    }

    pub const fn mark(&self, mut left: usize) -> Result<sql::Mark<'_, L>, usize> {
        let (own, mut rest): (_, &[Self]) = match self {
            Self::Value { leaf, null } => (Some(sql::Mark::Leaf(leaf, *null)), &[]),
            Self::Group { items, null: true } => (Some(sql::Mark::Whole(self.count())), items),
            Self::Group { items, null: false } => (None, items),
        };
        if let Some(own) = own {
            match left.checked_sub(1) {
                None => return Ok(own),
                Some(next) => left = next,
            }
        }
        while let [item, tail @ ..] = rest {
            match item.mark(left) {
                Err(next) => left = next,
                found => return found,
            }
            rest = tail;
        }
        Err(left)
    }

    pub const fn pair<'a>(&'a self, other: &'a Self, at: usize) -> sql::Pair<'a, L> {
        match (self.mark(at), other.mark(at)) {
            (Ok(sql::Mark::Leaf(a, x)), Ok(sql::Mark::Leaf(b, y))) if x == y => {
                sql::Pair::Leaves(a, b)
            }
            (Ok(sql::Mark::Whole(a)), Ok(sql::Mark::Whole(b))) if a == b => sql::Pair::Same,
            (Err(_), Err(_)) => sql::Pair::End,
            _ => sql::Pair::Apart,
        }
    }
}
