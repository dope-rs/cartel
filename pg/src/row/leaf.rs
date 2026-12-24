use crate::value;
use cartel_core::sql;
use o3::data::bytes::write;

pub(super) type Column = sql::Column<Leaf>;

#[derive(Clone, Copy, Debug)]
pub struct Leaf {
    pub(crate) types: &'static [u32],
    pub(crate) arrays: &'static [u32],
    pub(crate) text: bool,
    pub(crate) holes: bool,
    pub(crate) sure: bool,
}

const fn is_equal(mut a: &[u32], mut b: &[u32]) -> bool {
    while let ([x, xs @ ..], [y, ys @ ..]) = (a, b) {
        if *x != *y {
            return false;
        }
        a = xs;
        b = ys;
    }
    a.is_empty() && b.is_empty()
}

impl Leaf {
    pub(crate) const VOID: Column = Column::Value {
        leaf: Self {
            types: &[value::Oid::VOID.one],
            arrays: &[],
            text: true,
            holes: false,
            sure: true,
        },
        null: true,
    };

    const fn is_one(&self, other: &Self) -> bool {
        self.holes == other.holes
            && is_equal(self.types, other.types)
            && is_equal(self.arrays, other.arrays)
    }

    pub(crate) const fn is_same(one: &Column, two: &Column) -> bool {
        let mut at = 0;
        loop {
            use cartel_core::sql::Pair;
            match one.pair(two, at) {
                Pair::Leaves(a, b) if a.is_one(b) => {}
                Pair::Same => {}
                Pair::End => return true,
                Pair::Leaves(..) | Pair::Apart => return false,
            }
            at += 1;
        }
    }

    pub(crate) const fn is_sure(columns: &Column) -> bool {
        let mut at = 0;
        while let Ok(mark) = columns.mark(at) {
            if matches!(mark, sql::Mark::Leaf(Self { sure: false, .. }, _)) {
                return false;
            }
            at += 1;
        }
        true
    }

    pub(crate) const fn codes<const N: usize>(columns: &Column) -> write::Fixed<N> {
        let count = columns.count() as u16;
        let mut codes = write::Fixed::new(&count.to_be_bytes());
        let mut at = 0;
        while let Ok(mark) = columns.mark(at) {
            if let sql::Mark::Leaf(leaf, _) = mark {
                codes = codes.and(&[0, !leaf.text as u8]);
            }
            at += 1;
        }
        codes
    }
}
