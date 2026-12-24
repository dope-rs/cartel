use crate::{
    conn::{link, tx},
    db::config::opening,
    stmt::{args, owned},
};
use dope_fiber::resource;
use std::{cell, marker};

/// a file before its service: what a call writes here stays by `commit`, and lent rows do not outlive the call
///
/// ```compile_fail,E0277
/// # #[derive(sqlite::Table)]
/// # struct Row { id: i64 }
/// #[sqlite::queries]
/// impl Row {
///     fn all() -> Rows<Row> { "SELECT id FROM rows" }
/// }
/// fn look(stage: &sqlite::Staged<Row>) {
///     let _ = Row::all().run(stage);
/// }
/// ```
#[must_use = "a stage that is dropped is undone"]
pub struct Staged<S> {
    link: cell::RefCell<Box<link::Link>>,
    opening: opening::Opening,
    is_moved: bool,
    model: marker::PhantomData<fn() -> S>,
}

/// a stage that may be committed: a migration has left no row without a parent
pub(super) struct Whole {
    link: Box<link::Link>,
    opening: opening::Opening,
    is_moved: bool,
}

impl Whole {
    fn commit(mut self) -> Result<Self, crate::Error> {
        use crate::conn::control::Control;
        let end = self.opening.control(&mut self.link, Control::Commit);
        end.map_err(|error| self.link.tx.failed(error))?;
        Ok(self)
    }
}

impl<S> Staged<S> {
    pub(super) const fn new(
        link: Box<link::Link>,
        opening: opening::Opening,
        is_moved: bool,
    ) -> Self {
        Self {
            link: cell::RefCell::new(link),
            opening,
            is_moved,
            model: marker::PhantomData,
        }
    }

    pub(super) fn whole(self) -> Result<Whole, crate::Error> {
        let mut link = self.link.into_inner();
        link.tx.enter(tx::Tx::WHOLE)?;
        if self.is_moved {
            use crate::db::config::schema::Upgrade;
            Upgrade::check(&link.tx.db)?;
        }
        Ok(Whole {
            link,
            opening: self.opening,
            is_moved: self.is_moved,
        })
    }

    pub fn commit(self) -> Result<(), crate::Error> {
        self.whole()?.commit().map(drop)
    }
}

impl<S: crate::Catalog> Staged<S> {
    pub(super) fn end(self) -> Result<Box<link::Link>, crate::Error> {
        let Whole {
            mut link,
            mut opening,
            is_moved,
        } = self.whole()?.commit()?;
        if is_moved {
            link.tx.db.keys(true)?;
            while opening.again(link.install(S::LISTS))?.is_none() {}
        }
        link.settle();
        Ok(link)
    }

    pub fn run<T: dope_fiber::Service<Input = crate::Database<S>>>(
        self,
        service: T,
    ) -> Result<T::Output, resource::Error<crate::Error>> {
        use crate::db::kept::Serve;
        use dope::native::Engine;
        use dope_fiber::Service as _;
        use dope_manifold::log::Stderr;
        use std::cell::Cell;
        let link = self.end().map_err(resource::Error::Open)?;
        Serve(service).run::<Engine, Stderr, 0>(&Cell::new(Some(link)))
    }
}

impl<'p, S, Q> crate::Source<'p, Q> for &Staged<S>
where
    Q: for<'a> crate::Query<Answer: owned::Owned, Params<'a>: args::Args>,
    S: crate::Catalog + crate::Holds<Q::Model>,
{
    type Call = Result<<Q::Answer as owned::Owned>::Own, crate::Error>;

    fn start(self, params: Q::Params<'p>, _: cartel_core::Pass) -> Self::Call {
        use crate::stmt::{index::Index, owned::Owned};
        use dope_fiber::ask::Full;
        let mut link = self
            .link
            .try_borrow_mut()
            .map_err(|_busy| crate::Error::Full(Full(1)))?;
        link.tx.enter(tx::Tx::WHOLE)?;
        let mut held = Q::Answer::NONE;
        let mut next = link.start(Index::of::<S, Q>(), &params)?;
        while let Some(stand) = next {
            next = link.rows::<Q::Answer>(stand, &mut held)?;
            if next.is_some() {
                link.tx.db.clock.begin();
            }
        }
        Q::Answer::end(held, link.changed::<Q::Answer>())
    }
}
