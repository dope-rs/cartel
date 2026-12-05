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
