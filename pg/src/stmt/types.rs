#[derive(Clone, Copy)]
pub enum Types {
    End,
    Next(u32, &'static Types),
}

impl Types {
    pub(crate) const fn at(mut self, mut left: u16) -> u32 {
        while left != 0
            && let Self::Next(oid, tail) = self
        {
            left -= 1;
            if left == 0 {
                return oid;
            }
            self = *tail;
        }
        0
    }

    pub(super) const fn is_same(mut self, mut other: Self) -> bool {
        while let (Self::Next(one, tail), Self::Next(two, rest)) = (self, other) {
            if one != two {
                return false;
            }
            self = *tail;
            other = *rest;
        }
        matches!((self, other), (Self::End, Self::End))
    }

    pub(super) const fn count(mut self) -> usize {
        let mut count = 0;
        while let Self::Next(_, tail) = self {
            count += 1;
            self = *tail;
        }
        count
    }
}
