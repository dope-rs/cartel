use o3::data::bytes::scan;

#[derive(Clone, Copy)]
pub struct Plan {
    pub(crate) lists: &'static [&'static [crate::Stmt]],
    pub(crate) count: usize,
    pub(crate) asks: bool,
    pub(crate) calls: bool,
}

const fn is_of_one(list: &[crate::Stmt]) -> bool {
    let mut rest = list;
    while let [stmt, tail @ ..] = rest {
        use crate::{
            Query as _,
            stmt::look::{Homes, Unique},
        };
        let name = stmt.name.as_bytes();
        if !scan::Equal::matches(stmt.model().as_bytes(), list[0].model().as_bytes())
            || scan::Equal::matches(name, Unique::NAME.as_bytes())
            || scan::Equal::matches(name, Homes::NAME.as_bytes())
        {
            return false;
        }
        rest = tail;
    }
    true
}

const fn is_apart(mut list: &[crate::Stmt], others: &[crate::Stmt]) -> bool {
    let ([first, ..], [other, ..]) = (list, others) else {
        return true;
    };
    if !scan::Equal::matches(first.model().as_bytes(), other.model().as_bytes()) {
        return true;
    }
    while let [one, tail @ ..] = list {
        let mut rest = others;
        while let [other, tail @ ..] = rest {
            if scan::Equal::matches(one.name.as_bytes(), other.name.as_bytes()) {
                return false;
            }
            rest = tail;
        }
        list = tail;
    }
    true
}

impl Plan {
    pub(crate) const NONE: Self = Self {
        lists: &[],
        count: 0,
        asks: false,
        calls: false,
    };

    pub(crate) const fn of<S: crate::Catalog>() -> Self {
        const {
            use cartel_core::Place;
            let mut plan = Self {
                lists: S::LISTS,
                count: Place::count(S::LISTS),
                asks: false,
                calls: false,
            };
            let mut lists = S::LISTS;
            while let [list, others @ ..] = lists {
                assert!(
                    is_of_one(list),
                    "a list of a catalog holds the statements of one model"
                );
                let mut rest = *list;
                while let [stmt, tail @ ..] = rest {
                    use crate::stmt::look::{Look, Terms};
                    plan.asks |= matches!(stmt.look, Look::Ask(Terms { table: Some(_), .. }));
                    plan.calls |= !stmt.look.calls().is_empty();
                    assert!(
                        is_apart(&[*stmt], tail),
                        "two statements of a model have one name"
                    );
                    rest = tail;
                }
                let mut rest = others;
                while let [other, tail @ ..] = rest {
                    assert!(
                        is_apart(list, other),
                        "two models of a catalog have one name and a query of one name, rename a model"
                    );
                    rest = tail;
                }
                lists = others;
            }
            plan
        }
    }
}
