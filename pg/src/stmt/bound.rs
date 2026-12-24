use crate::{lane, row, sql, value};
use dope_fiber::ask::{self, flow};
use dope_manifold::io;
use o3::data::bytes::write;

pub struct Bound<'a, Q: crate::Query, const HELD: bool>(Q::Params<'a>, cartel_core::Long);

impl<'a, Q: crate::Query, const HELD: bool> Bound<'a, Q, HELD> {
    pub(crate) fn new(params: Q::Params<'a>) -> Self {
        Self(params, cartel_core::Long::default())
    }
}

impl<Q, const HELD: bool> cartel_core::Write for Bound<'_, Q, HELD>
where
    Q: for<'a> crate::Query<Params<'a>: crate::Args, Answer: crate::Answer>,
{
    const MOST: usize = i32::MAX as usize;
    type Error = crate::Error;

    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        use crate::stmt::frame::Frame;
        Frame::<Q>::bind(&self.0, out).map_err(crate::Error::Send)
    }

    fn need(error: &crate::Error, count: usize) -> Option<usize> {
        match error {
            crate::Error::Send(value::Refused::Room { need, .. }) => Some(count + need),
            _ => None,
        }
    }

    fn over(need: usize) -> crate::Error {
        let spare = <Self as cartel_core::Write>::MOST;
        crate::Error::Send(value::Refused::Room { need, spare })
    }
}

impl<Q, const HELD: bool> ask::Note<crate::Error> for Bound<'_, Q, HELD>
where
    Q: for<'a> crate::Query<Params<'a>: crate::Args, Answer: crate::Answer>,
{
    fn note(
        &self,
        from: usize,
        space: &mut io::Space<'_, io::Apart>,
    ) -> Result<Option<usize>, crate::Error> {
        self.1.note(self, from, space)
    }
}

impl<S, Q, const HELD: bool> ask::Shape<lane::Pg<S>> for Bound<'_, Q, HELD>
where
    S: crate::Catalog + crate::Holds<Q::Model>,
    Q: for<'a> crate::Query<Params<'a>: crate::Args, Answer: crate::Answer>,
{
    type Up = ask::Noted;
    type View<'l> = <Q::Answer as crate::Answer>::View<'l>;
    type Owned = <Q::Answer as crate::Answer>::Own;
    type Error = crate::Error;

    fn view<'l>(reply: lane::Reply, bytes: &'l [u8]) -> Result<Self::View<'l>, crate::Error> {
        use crate::Answer;
        Q::Answer::view(reply.count(bytes)?, bytes)
    }

    fn to_owned(view: Self::View<'_>) -> Result<Self::Owned, crate::Error> {
        use crate::Answer;
        Q::Answer::own(view)
    }

    fn is_kept(&self) -> bool {
        const {
            use crate::Stmt;
            Stmt::is_write::<Q>() && !HELD
        }
    }

    fn open(&self, why: Option<crate::Fault>) -> crate::Error {
        crate::Error::Unknown { name: Q::NAME, why }
    }
}

impl<S, Q, T, const HELD: bool> flow::Piece<lane::Pg<S>> for Bound<'_, Q, HELD>
where
    S: crate::Catalog + crate::Holds<Q::Model>,
    Q: for<'p> crate::Query<Params<'p>: crate::Args, Answer = sql::Stream<T>>,
    T: row::Read,
{
    type Up = ask::Noted;
    type View<'l> = T::View<'l>;
    type Owned = T::Own;
    type Error = crate::Error;

    fn size(bytes: &[u8]) -> Result<Option<usize>, crate::Error> {
        use crate::wire::head;
        match head(bytes)? {
            Some((b'D', len)) if len <= bytes.len() => Ok(Some(len)),
            _ => Ok(None),
        }
    }

    fn view(bytes: &[u8]) -> Result<T::View<'_>, crate::Error> {
        use crate::Row;
        Row::<T>::one(bytes)
    }

    fn to_owned(view: T::View<'_>) -> Result<T::Own, crate::Error> {
        T::own(view).map_err(crate::Error::Own)
    }

    fn end(reply: lane::Reply, rest: &[u8]) -> Result<(), crate::Error> {
        reply.count(rest).map(drop)
    }
}
