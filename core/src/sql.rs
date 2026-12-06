use std::marker::PhantomData;

#[derive(Debug)]
pub struct First;
#[derive(Debug)]
pub struct Many;
#[derive(Debug)]
pub struct Stream;
#[derive(Debug)]
pub struct Scalar;
#[derive(Debug)]
pub struct Command;

#[derive(Debug)]
pub struct Rows<R>(PhantomData<fn() -> R>);

#[derive(Debug)]
pub enum FinishError<E, F> {
    Operation(E),
    Commit(F),
    Rollback { operation: E, rollback: F },
}

impl<E, F> FinishError<E, F> {
    pub fn settle<T>(outcome: Result<T, E>, finish: Result<(), F>) -> Result<T, Self> {
        match (outcome, finish) {
            (Ok(value), Ok(())) => Ok(value),
            (Ok(_), Err(error)) => Err(Self::Commit(error)),
            (Err(error), Ok(())) => Err(Self::Operation(error)),
            (Err(cause), Err(rollback)) => Err(Self::Rollback {
                operation: cause,
                rollback,
            }),
        }
    }
}

#[doc(hidden)]
pub trait Output<M> {
    type Row;
}

impl<R> Output<First> for Option<R> {
    type Row = R;
}
impl<R> Output<Many> for Vec<R> {
    type Row = R;
}
impl<R> Output<Stream> for Rows<R> {
    type Row = R;
}
impl<R> Output<Scalar> for Option<Option<R>> {
    type Row = R;
}
impl Output<Command> for () {
    type Row = ();
}
