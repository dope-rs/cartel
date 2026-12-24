use crate::{db::tx, lane, sql, wire};
use dope_fiber::ask::{self, hold, part};
use std::{marker, num, pin, task};

type Asked<'t, S> = part::Values<ask::Asked<ask::Ask<lane::Pg<S>, tx::Word, hold::On<'t>>>>;

pub(super) struct Save<'t, S: crate::Catalog> {
    hold: &'t hold::Hold<lane::Pg<S>>,
    asked: Option<(num::NonZeroU8, Asked<'t, S>)>,
}

impl<'t, S: crate::Catalog> Save<'t, S> {
    pub(super) fn new(hold: &'t hold::Hold<lane::Pg<S>>, parent: u8) -> Self {
        let depth = num::NonZeroU8::MIN.checked_add(parent);
        let asked = depth.map(|depth| {
            let word = tx::Word::Point(wire::Point::Save, depth);
            (depth, hold.ask(word.ask(), word).into_owned())
        });
        Self { hold, asked }
    }
}

impl<'t, S: crate::Catalog> dope_fiber::Op for Save<'t, S> {
    type Output = Result<Savepoint<'t, S>, crate::Error>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use std::task::ready;
        let this = self.get_mut();
        let (depth, asked) = this.asked.as_mut().ok_or(crate::Error::Depth)?;
        ready!(pin::Pin::new(asked).poll(turn))?;
        task::Poll::Ready(Ok(Savepoint {
            hold: this.hold,
            depth: *depth,
        }))
    }
}

#[must_use]
pub struct Savepoint<'t, S: crate::Catalog> {
    hold: &'t hold::Hold<lane::Pg<S>>,
    depth: num::NonZeroU8,
}

impl<S: crate::Catalog> Savepoint<'_, S> {
    pub fn savepoint(
        &mut self,
    ) -> impl dope_fiber::Op<Output = Result<Savepoint<'_, S>, crate::Error>> {
        Save::new(self.hold, self.depth.get())
    }

    pub fn rollback(&mut self) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        let word = tx::Word::Point(wire::Point::Rollback, self.depth);
        self.hold.ask(word.ask(), word).into_owned()
    }

    pub fn release(self) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        let word = tx::Word::Point(wire::Point::Release, self.depth);
        self.hold.ask(word.ask(), word).into_owned()
    }
}

impl<'a, 'h, S: crate::Catalog, Q> crate::Source<'a, Q> for &'h Savepoint<'_, S>
where
    Q: crate::Query<Answer: crate::Answer<Mode = ()>>,
    crate::Call<(&'h hold::Hold<lane::Pg<S>>, u8), ()>: crate::Source<'a, Q>,
{
    type Call = <crate::Call<(&'h hold::Hold<lane::Pg<S>>, u8), ()> as crate::Source<'a, Q>>::Call;

    fn start(self, params: Q::Params<'a>, pass: cartel_core::Pass) -> Self::Call {
        crate::Call((self.hold, self.depth.get()), marker::PhantomData::<()>).start(params, pass)
    }
}

impl<'a, 'h, S: crate::Catalog, Q, T> crate::Source<'a, Q> for &'h mut Savepoint<'_, S>
where
    Q: crate::Query<Answer = sql::Stream<T>>,
    crate::Call<(&'h hold::Hold<lane::Pg<S>>, u8), sql::Stream<T>>: crate::Source<'a, Q>,
{
    type Call = <crate::Call<(&'h hold::Hold<lane::Pg<S>>, u8), sql::Stream<T>> as crate::Source<
        'a,
        Q,
    >>::Call;

    fn start(self, params: Q::Params<'a>, pass: cartel_core::Pass) -> Self::Call {
        crate::Call(
            (self.hold, self.depth.get()),
            marker::PhantomData::<sql::Stream<T>>,
        )
        .start(params, pass)
    }
}
