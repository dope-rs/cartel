#[doc(hidden)]
pub const fn eq(left: &str, right: &str) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left.as_bytes()[index] != right.as_bytes()[index] {
            return false;
        }
        index += 1;
    }
    true
}

use std::{borrow::Borrow, marker::PhantomData};

#[doc(hidden)]
pub trait Projection {
    type Shape;
}

#[doc(hidden)]
pub trait Fields: Projection + Copy {
    const VALUE: Self;
}

#[derive(Debug)]
pub struct Column<T, S = T>(PhantomData<fn(&T) -> S>);

impl<T, S> Copy for Column<T, S> {}
impl<T, S> Clone for Column<T, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T, S> Column<T, S> {
    pub const VALUE: Self = Self(PhantomData);

    pub fn eq<R: Operand<T>>(self, right: R) -> Predicate<R::Parameters> {
        Predicate(right.parameters())
    }

    pub fn ne<R: Operand<T>>(self, right: R) -> Predicate<R::Parameters> {
        Predicate(right.parameters())
    }

    pub fn gt<R: Operand<T>>(self, right: R) -> Predicate<R::Parameters> {
        Predicate(right.parameters())
    }

    pub fn ge<R: Operand<T>>(self, right: R) -> Predicate<R::Parameters> {
        Predicate(right.parameters())
    }

    pub fn lt<R: Operand<T>>(self, right: R) -> Predicate<R::Parameters> {
        Predicate(right.parameters())
    }

    pub fn le<R: Operand<T>>(self, right: R) -> Predicate<R::Parameters> {
        Predicate(right.parameters())
    }

    pub fn set<'p, P: ?Sized>(self, value: &'p P) -> Assignment<&'p P>
    where
        T: Borrow<P>,
    {
        Assignment(value)
    }

    pub fn asc(self) -> Order {
        Order
    }

    pub fn desc(self) -> Order {
        Order
    }
}

impl<T, S> Column<Option<T>, S> {
    pub fn is_null(self) -> Predicate<()> {
        Predicate(())
    }

    pub fn is_not_null(self) -> Predicate<()> {
        Predicate(())
    }
}

impl<T, S> Projection for Column<T, S> {
    type Shape = S;
}

#[doc(hidden)]
pub trait Operand<T: ?Sized> {
    type Parameters;
    fn parameters(self) -> Self::Parameters;
}

impl<'p, T: Borrow<P> + ?Sized, P: ?Sized> Operand<T> for &'p P {
    type Parameters = Self;
    fn parameters(self) -> Self {
        self
    }
}

impl<T, S> Operand<T> for Column<T, S> {
    type Parameters = ();
    fn parameters(self) {}
}

#[derive(Debug)]
pub struct Predicate<P>(P);

impl<P> Predicate<P> {
    pub fn and<R>(self, right: Predicate<R>) -> Predicate<(P, R)> {
        Predicate((self.0, right.0))
    }

    pub fn or<R>(self, right: Predicate<R>) -> Predicate<(P, R)> {
        Predicate((self.0, right.0))
    }

    pub fn not(self) -> Self {
        self
    }
}

#[derive(Debug)]
pub struct Assignment<P>(P);

#[doc(hidden)]
pub trait Assignments {
    type Parameters;
    fn parameters(self) -> Self::Parameters;
}

impl<P> Assignments for Assignment<P> {
    type Parameters = P;
    fn parameters(self) -> P {
        self.0
    }
}

impl<A: Assignments, B: Assignments> Assignments for (A, B) {
    type Parameters = (A::Parameters, B::Parameters);
    fn parameters(self) -> Self::Parameters {
        (self.0.parameters(), self.1.parameters())
    }
}

impl<A: Assignments, B: Assignments, C: Assignments> Assignments for (A, B, C) {
    type Parameters = (A::Parameters, B::Parameters, C::Parameters);
    fn parameters(self) -> Self::Parameters {
        (
            self.0.parameters(),
            self.1.parameters(),
            self.2.parameters(),
        )
    }
}

impl<A: Assignments, B: Assignments, C: Assignments, D: Assignments> Assignments for (A, B, C, D) {
    type Parameters = (A::Parameters, B::Parameters, C::Parameters, D::Parameters);
    fn parameters(self) -> Self::Parameters {
        (
            self.0.parameters(),
            self.1.parameters(),
            self.2.parameters(),
            self.3.parameters(),
        )
    }
}

impl<A: Assignments, B: Assignments, C: Assignments, D: Assignments, E: Assignments> Assignments
    for (A, B, C, D, E)
{
    type Parameters = (
        A::Parameters,
        B::Parameters,
        C::Parameters,
        D::Parameters,
        E::Parameters,
    );
    fn parameters(self) -> Self::Parameters {
        (
            self.0.parameters(),
            self.1.parameters(),
            self.2.parameters(),
            self.3.parameters(),
            self.4.parameters(),
        )
    }
}

#[derive(Debug)]
pub struct Order;

#[doc(hidden)]
pub trait Ordering {}
impl Ordering for Order {}

impl<A: Projection, B: Projection> Projection for (A, B) {
    type Shape = (A::Shape, B::Shape);
}

impl<A: Fields, B: Fields> Fields for (A, B) {
    const VALUE: Self = (A::VALUE, B::VALUE);
}

#[doc(hidden)]
pub trait Count {
    type Parameters;
    fn parameters(self) -> Self::Parameters;
}

impl Count for i64 {
    type Parameters = ();
    fn parameters(self) {}
}

impl Count for &i64 {
    type Parameters = Self;
    fn parameters(self) -> Self {
        self
    }
}

#[derive(Debug)]
pub struct One;
#[derive(Debug)]
pub struct First;
#[derive(Debug)]
pub struct Many;
#[derive(Debug)]
pub struct Stream;
#[derive(Debug)]
pub struct Scalar;
#[derive(Debug)]
pub struct Value;
#[derive(Debug)]
pub struct OptionalValue;
#[derive(Debug)]
pub struct Command;
#[derive(Debug)]
pub struct Required;

#[derive(Debug)]
pub struct Rows<R>(PhantomData<fn() -> R>);

#[doc(hidden)]
pub trait Output<M> {
    type Row;
}

impl<R> Output<One> for R {
    type Row = R;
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
impl<R> Output<Value> for R {
    type Row = R;
}
impl<R> Output<OptionalValue> for Option<R> {
    type Row = R;
}
impl Output<Command> for () {
    type Row = ();
}
impl Output<Required> for () {
    type Row = ();
}

#[derive(Debug)]
pub struct Query<F, R, P, M = ()> {
    parameters: P,
    marker: PhantomData<fn() -> (F, R, M)>,
}

impl<F, R, P, M> Query<F, R, P, M> {
    fn new(parameters: P) -> Self {
        Self {
            parameters,
            marker: PhantomData,
        }
    }

    #[doc(hidden)]
    pub fn parameters(self) -> P {
        self.parameters
    }
}

impl<F: Fields, R, P> Query<F, R, P> {
    pub fn filter<A>(self, predicate: impl FnOnce(F) -> Predicate<A>) -> Query<F, R, (P, A)> {
        Query::new((self.parameters, predicate(F::VALUE).0))
    }

    pub fn select<A: Projection>(self, projection: impl FnOnce(F) -> A) -> Query<F, A::Shape, P> {
        let _ = projection(F::VALUE);
        Query::new(self.parameters)
    }

    pub fn join<J: Table>(
        self,
        on: impl FnOnce(F, J::Fields) -> Predicate<()>,
    ) -> Query<(F, J::Fields), (R, <J::Fields as Projection>::Shape), P> {
        let _ = on(F::VALUE, J::Fields::VALUE);
        Query::new(self.parameters)
    }

    pub fn order_by<O: Ordering>(self, ordering: impl FnOnce(F) -> O) -> Self {
        let _ = ordering(F::VALUE);
        self
    }

    pub fn limit<C: Count>(self, limit: C) -> Query<F, R, (P, C::Parameters)> {
        Query::new((self.parameters, limit.parameters()))
    }

    pub fn offset<C: Count>(self, offset: C) -> Query<F, R, (P, C::Parameters)> {
        Query::new((self.parameters, offset.parameters()))
    }

    pub fn one(self) -> Query<F, R, P, One> {
        Query::new(self.parameters)
    }

    pub fn first(self) -> Query<F, R, P, First> {
        Query::new(self.parameters)
    }

    pub fn all(self) -> Query<F, R, P, Many> {
        Query::new(self.parameters)
    }

    pub fn value(self) -> Query<F, R, P, Value> {
        Query::new(self.parameters)
    }

    pub fn optional_value(self) -> Query<F, R, P, OptionalValue> {
        Query::new(self.parameters)
    }

    pub fn stream(self) -> Query<F, R, P, Stream> {
        Query::new(self.parameters)
    }

    pub fn update<A: Assignments>(
        self,
        assignments: impl FnOnce(F) -> A,
    ) -> Query<F, (), (P, A::Parameters), Command> {
        Query::new((self.parameters, assignments(F::VALUE).parameters()))
    }

    pub fn delete(self) -> Query<F, (), P, Command> {
        Query::new(self.parameters)
    }
}

impl<F: Fields, P> Query<F, (), P, Command> {
    pub fn required(self) -> Query<F, (), P, Required> {
        Query::new(self.parameters)
    }

    pub fn returning<A: Projection>(
        self,
        projection: impl FnOnce(F) -> A,
    ) -> Query<F, A::Shape, P> {
        let _ = projection(F::VALUE);
        Query::new(self.parameters)
    }
}

pub trait Table {
    type Fields: Fields;

    fn filter<P>(
        predicate: impl FnOnce(Self::Fields) -> Predicate<P>,
    ) -> Query<Self::Fields, <Self::Fields as Projection>::Shape, ((), P)> {
        Query::<Self::Fields, <Self::Fields as Projection>::Shape, ()>::new(()).filter(predicate)
    }

    fn select<P: Projection>(
        projection: impl FnOnce(Self::Fields) -> P,
    ) -> Query<Self::Fields, P::Shape, ()> {
        Query::<Self::Fields, <Self::Fields as Projection>::Shape, ()>::new(()).select(projection)
    }

    fn join<J: Table>(
        on: impl FnOnce(Self::Fields, J::Fields) -> Predicate<()>,
    ) -> Query<
        (Self::Fields, J::Fields),
        (
            <Self::Fields as Projection>::Shape,
            <J::Fields as Projection>::Shape,
        ),
        (),
    > {
        Query::<Self::Fields, <Self::Fields as Projection>::Shape, ()>::new(()).join::<J>(on)
    }

    fn all() -> Query<Self::Fields, <Self::Fields as Projection>::Shape, (), Many> {
        Query::<Self::Fields, <Self::Fields as Projection>::Shape, ()>::new(()).all()
    }

    fn insert<A: Assignments>(
        assignments: impl FnOnce(Self::Fields) -> A,
    ) -> Query<Self::Fields, (), A::Parameters, Command> {
        Query::new(assignments(Self::Fields::VALUE).parameters())
    }
}
