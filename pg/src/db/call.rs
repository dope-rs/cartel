use crate::{lane, row, sql};
use dope_fiber::ask::{self, flow, hold};
use std::marker;

pub struct Call<D, M>(pub(crate) D, pub(crate) marker::PhantomData<M>);

impl<'a, S, Q> crate::Source<'a, Q> for Call<ask::Handle<lane::Pg<S>>, ()>
where
    S: crate::Catalog + crate::Holds<Q::Model>,
    Q: for<'p> crate::Query<Params<'p>: crate::Args, Answer: crate::Answer>,
{
    type Call = ask::Asked<ask::Ask<lane::Pg<S>, crate::Bound<'a, Q, false>, ask::Any>>;

    fn start(self, params: Q::Params<'a>, _: cartel_core::Pass) -> Self::Call {
        let query = lane::Ask::query::<S, Q, false>(0);
        self.0.ask(query, crate::Bound::<Q, false>::new(params))
    }
}

impl<'a, 'h, S, Q> crate::Source<'a, Q> for Call<(&'h hold::Hold<lane::Pg<S>>, u8), ()>
where
    S: crate::Catalog + crate::Holds<Q::Model>,
    Q: for<'p> crate::Query<Params<'p>: crate::Args, Answer: crate::Answer>,
{
    type Call = ask::Asked<ask::Ask<lane::Pg<S>, crate::Bound<'a, Q, true>, hold::On<'h>>>;

    fn start(self, params: Q::Params<'a>, _: cartel_core::Pass) -> Self::Call {
        let (hold, depth) = self.0;
        let query = lane::Ask::query::<S, Q, true>(depth);
        hold.ask(query, crate::Bound::<Q, true>::new(params))
    }
}

impl<'a, S, Q, T> crate::Source<'a, Q> for Call<ask::Handle<lane::Pg<S>>, sql::Stream<T>>
where
    S: crate::Catalog + crate::Holds<Q::Model>,
    Q: for<'p> crate::Query<Params<'p>: crate::Args, Answer = sql::Stream<T>>,
    T: row::Read,
{
    type Call = flow::Flow<lane::Pg<S>, crate::Bound<'a, Q, false>, hold::Start<lane::Pin>>;

    fn start(self, params: Q::Params<'a>, _: cartel_core::Pass) -> Self::Call {
        const {
            use crate::Stmt;
            assert!(
                !Stmt::is_write::<Q>(),
                "a write that streams would be kept before its rows are read, run it in a transaction"
            )
        }
        let query = lane::Ask::stream::<S, Q>(0);
        let piece = crate::Bound::<Q, false>::new(params);
        self.0.stream(query, lane::Pin::Tx, piece)
    }
}

impl<'a, 'h, S, Q, T> crate::Source<'a, Q>
    for Call<(&'h hold::Hold<lane::Pg<S>>, u8), sql::Stream<T>>
where
    S: crate::Catalog + crate::Holds<Q::Model>,
    Q: for<'p> crate::Query<Params<'p>: crate::Args, Answer = sql::Stream<T>>,
    T: row::Read,
{
    type Call = flow::Flow<lane::Pg<S>, crate::Bound<'a, Q, true>, hold::On<'h>>;

    fn start(self, params: Q::Params<'a>, _: cartel_core::Pass) -> Self::Call {
        let (hold, depth) = self.0;
        let query = lane::Ask::stream::<S, Q>(depth);
        hold.flow(query, crate::Bound::<Q, true>::new(params))
    }
}
