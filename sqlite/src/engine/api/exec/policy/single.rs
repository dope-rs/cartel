use crate::{api, catalogs, row};
use api::{exec, stmt};
use exec::rows;
use row::modes::{self, Kind as _};
use std::{convert, ops};

#[repr(transparent)]
pub(crate) struct Single<I, const REQUIRED: bool>(pub(crate) I);

pub(crate) trait Cardinality<T> {
    type Output;

    fn finish(value: Option<T>) -> Result<Self::Output, crate::Error>;
}

impl<I, T> Cardinality<T> for Single<I, true> {
    type Output = T;

    fn finish(value: Option<T>) -> Result<T, crate::Error> {
        value.ok_or(crate::Error::QueryReturnedNoRows)
    }
}

impl<I, T> Cardinality<T> for Single<I, false> {
    type Output = Option<T>;

    fn finish(value: Option<T>) -> Result<Self::Output, crate::Error> {
        Ok(value)
    }
}

impl<'query, R, Q, const REQUIRED: bool> exec::Mode<'query>
    for exec::Rows<R, Q, Single<<R::Retention as modes::Kind>::Init<'query>, REQUIRED>>
where
    R: row::raw::Decode + 'query,
    Q: catalogs::TypedQuery,
    Single<<R::Retention as modes::Kind>::Init<'query>, REQUIRED>: Cardinality<R::Borrowed<'query>>,
{
    type State = rows::Scan<(
        <R::Retention as modes::Kind>::State<'query, ()>,
        Option<R::Borrowed<'query>>,
    )>;
    type Output = <Single<<R::Retention as modes::Kind>::Init<'query>, REQUIRED> as Cardinality<
        R::Borrowed<'query>,
    >>::Output;
    type Break = convert::Infallible;

    fn start(self, config: &crate::config::Config) -> Result<Self::State, crate::Error> {
        let Single(init) = self.0;
        let (remaining, bytes) = rows::limits(config);
        Ok(((R::Retention::start(init, 1)?, None), remaining, bytes))
    }

    fn row(
        statement: &mut stmt::Prepared<'_>,
        ((retention, first), remaining, bytes): &mut Self::State,
        config: &crate::config::Config,
    ) -> Result<ops::ControlFlow<Self::Break>, crate::Error> {
        let mut reader = rows::reader::<R>(statement, config, remaining, *bytes)?;
        let value = R::borrow(&mut reader)?;
        if first.is_none() {
            *first = Some(R::retain(value, retention)?);
        }
        Ok(ops::ControlFlow::Continue(()))
    }

    fn done(((_retention, first), _, _): Self::State) -> Result<Self::Output, crate::Error> {
        Single::<<R::Retention as modes::Kind>::Init<'query>, REQUIRED>::finish(first)
    }
}
