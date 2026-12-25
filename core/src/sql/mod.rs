use std::marker;

mod call;
mod called;
mod column;
mod input;
mod invalid;
mod lends;
mod mark;
mod names;
mod pair;
/// one reader of SQL for both databases; what only PostgreSQL asks of a text stands beside it
mod parse;
mod plain;
mod reach;
mod sealed;
mod told;
mod verb;
mod words;
#[doc(hidden)]
pub use call::Call;
#[doc(hidden)]
pub use called::Called;
#[doc(hidden)]
pub use column::Column;
pub use input::Input;
#[doc(hidden)]
pub use invalid::Invalid;
#[doc(hidden)]
pub use lends::Lends;
#[doc(hidden)]
pub use mark::Mark;
#[doc(hidden)]
pub use names::Names;
#[doc(hidden)]
pub use pair::Pair;
#[doc(hidden)]
pub use plain::Plain;
#[doc(hidden)]
pub use reach::Reach;
pub(crate) use sealed::Sealed;
#[doc(hidden)]
pub use told::Told;
#[doc(hidden)]
pub use verb::Verb;
#[doc(hidden)]
pub use words::Words;

#[doc(hidden)]
pub const TEMP: &str = "a temporary table stays in the connection and meets who uses it after you: `WITH rows AS (..)` keeps the rows for one statement";
#[doc(hidden)]
pub const GIVES: &str = "a SELECT gives rows: declare T, Option<T> or Vec<T> (i64 for count(*)), `()` and u64 are for writes";

/// never NULL
pub enum Required {}
/// may be NULL
pub enum Optional {}

impl Sealed for Required {}
impl Sealed for Optional {}

/// whether a value may be NULL, and what two of them give
pub trait Presence: Sealed {
    const REQUIRED: bool;
    type Wrap<T>;
    type Or<R: Presence>: Presence;
    type And<R: Presence>: Presence;
}

impl Presence for Required {
    const REQUIRED: bool = true;
    type Wrap<T> = T;
    type Or<R: Presence> = R;
    type And<R: Presence> = Self;
}

impl Presence for Optional {
    const REQUIRED: bool = false;
    type Wrap<T> = Option<T>;
    type Or<R: Presence> = Self;
    type And<R: Presence> = R;
}

/// a model that is inserted whole
#[doc(hidden)]
pub trait Insert {
    type Values<'a>
    where
        Self: 'a;
    fn values(&self) -> Self::Values<'_>;
}

/// a struct that a query builds of its columns
#[doc(hidden)]
pub trait Project {
    type Fields;
    type Row;
    fn project(fields: Self::Fields) -> Self::Row;
}

/// the rows of `R` as the struct of the query `Q`
#[doc(hidden)]
pub struct Select<Q: Project, R>(marker::PhantomData<(Q, R)>);

/// a model and the table that it stands for
#[doc(hidden)]
pub trait Table {
    type Columns;
    const TABLE: &'static str;
}

/// the type of the column at `I`
#[doc(hidden)]
pub trait Field<const I: usize> {
    type Value;
}

/// what went wrong in a transaction: a step of it, its end, or both
#[derive(Debug)]
pub enum Failure<E, F> {
    Step(E),
    Finish(F),
    Both { cause: E, finish: F },
}

impl<E, F> From<E> for Failure<E, F> {
    fn from(error: E) -> Self {
        Self::Step(error)
    }
}

impl<E, F> Failure<E, F> {
    pub fn settle<T>(outcome: Result<T, E>, end: Result<(), F>) -> Result<T, Self> {
        match (outcome, end) {
            (Ok(value), Ok(())) => Ok(value),
            (Ok(_), Err(finish)) => Err(Self::Finish(finish)),
            (Err(cause), Ok(())) => Err(Self::Step(cause)),
            (Err(cause), Err(finish)) => Err(Self::Both { cause, finish }),
        }
    }
}

/// declared `Vec<T>` or `Rows<T>`
#[doc(hidden)]
pub struct All<T>(marker::PhantomData<T>);
/// declared `T`
#[doc(hidden)]
pub struct One<T>(marker::PhantomData<T>);
/// declared `Option<T>`
#[doc(hidden)]
pub struct First<T>(marker::PhantomData<T>);
/// declared `Stream<T>`
#[doc(hidden)]
pub struct Stream<T>(marker::PhantomData<T>);
/// declared `()`; `true`: a row at least is written
#[doc(hidden)]
pub struct Done<const COUNT: bool>;
/// declared `u64`
#[doc(hidden)]
pub struct Count;
/// the answer `A` as values that borrow nothing
#[doc(hidden)]
pub struct Own<A>(marker::PhantomData<A>);

/// the function or operator `F` of SQL takes this type
#[doc(hidden)]
pub trait Takes<F> {
    type Gives;
}

impl Takes<i32> for i16 {
    type Gives = i32;
}

impl Takes<i64> for i16 {
    type Gives = i64;
}

impl Takes<i64> for i32 {
    type Gives = i64;
}

impl Takes<f32> for i16 {
    type Gives = f32;
}

impl Takes<f64> for i16 {
    type Gives = f64;
}

impl Takes<f64> for i32 {
    type Gives = f64;
}

impl Takes<f64> for f32 {
    type Gives = f64;
}
