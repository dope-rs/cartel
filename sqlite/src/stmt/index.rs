use crate::stmt::{answer, args};
use std::marker;

/// where the catalog holds a statement that answers `A`, and whether it counts the rows it changes
pub(crate) struct Index<A> {
    at: u16,
    is_counted: bool,
    answer: marker::PhantomData<fn() -> A>,
}

impl<A> Copy for Index<A> {}

impl<A> Clone for Index<A> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<A: answer::Answer> Index<A> {
    pub(crate) const fn of<S, Q>() -> Self
    where
        S: crate::Catalog + crate::Holds<Q::Model>,
        Q: for<'a> crate::Query<Params<'a>: args::Args, Answer = A>,
    {
        const {
            use crate::Stmt;
            use cartel_core::Place;
            let Place { at, item } = Place::of::<S, Q>(S::LISTS);
            assert!(
                item.is_same(&Stmt::of::<Q>()),
                "the catalog holds another statement in the place that this one names"
            );
            Self {
                at,
                is_counted: item.is_counted,
                answer: marker::PhantomData,
            }
        }
    }

    pub(crate) const fn at(self) -> u16 {
        self.at
    }

    pub(crate) const fn is_counted(self) -> bool {
        self.is_counted
    }
}
