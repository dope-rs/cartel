mod causes;
pub mod defaults;
pub mod feed;
mod long;
mod place;
mod places;
mod refusal;
mod refusals;
pub mod sql;
pub mod url;
mod write;

pub use causes::Causes;
pub use long::Long;
pub use place::Place;
pub use places::Places;
pub use refusal::Refusal;
pub use refusals::Refusals;
pub use write::Write;

/// what a function of the author does in a SELECT: `#[read]` or `#[write]`
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Calls {
    Read,
    Write,
}

/// a statement: its text, what it takes and what it answers; `queries` writes it
pub trait Query: Sized {
    type Model;
    type Params<'a>: 'a;
    type Answer;

    const INDEX: usize;
    const NAME: &str;
    const SQL: &str;
    const CALLS: Option<Calls> = None;
}

/// a catalog in which the statements of the model `M` stand, from `FIRST` on
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not prepare the statements of `{M}`",
    note = "name the model in the catalog"
)]
pub trait Holds<M> {
    const FIRST: usize;
}

/// a statement with its arguments; a database, a transaction or a savepoint runs it
#[must_use = "a call does nothing until a database runs it"]
pub struct Exec<'a, Q: Query>(pub Q::Params<'a>);

impl<'a, Q: Query> Exec<'a, Q> {
    pub fn run<D: Source<'a, Q>>(self, db: D) -> D::Call {
        const { D::ADMITS }
        db.start(self.0, Pass(()))
    }
}

/// only `Exec::run` starts a statement
#[doc(hidden)]
pub struct Pass(());

/// where a statement may run
pub trait Source<'a, Q: Query>: Sized {
    const ADMITS: () = ();
    type Call;

    fn start(self, params: Q::Params<'a>, pass: Pass) -> Self::Call;
}
