use crate::{api, catalogs, row};
use api::{exec, stmt};
use exec::rows;
use row::modes::{self, Kind as _};
use std::{convert, ops};

impl<'query, R: row::raw::Decode + 'query, Q: catalogs::TypedQuery> exec::Mode<'query>
    for exec::Rows<R, Q, modes::Input<'query>>
{
    type State = rows::Scan<modes::ArenaState<'query, R::Borrowed<'query>>>;
    type Output = &'query [R::Borrowed<'query>];
    type Break = convert::Infallible;

    fn start(self, config: &crate::config::Config) -> Result<Self::State, crate::Error> {
        let (remaining, bytes) = rows::limits(config);
        Ok((
            modes::Arena::start(self.0, config.result_rows())?,
            remaining,
            bytes,
        ))
    }

    fn row(
        statement: &mut stmt::Prepared<'_>,
        (arena, remaining, bytes): &mut Self::State,
        config: &crate::config::Config,
    ) -> Result<ops::ControlFlow<Self::Break>, crate::Error> {
        let mut reader = rows::reader::<R>(statement, config, remaining, *bytes)?;
        let value = R::borrow(&mut reader)?;
        let retained = R::retain(value, R::Retention::from_arena(arena))?;
        arena.push(retained)?;
        Ok(ops::ControlFlow::Continue(()))
    }

    fn done((arena, _, _): Self::State) -> Result<Self::Output, crate::Error> {
        Ok(arena.finish())
    }
}
