use crate::api;
use api::{exec, stmt::access::Access};
use std::{convert, ops};

pub(crate) struct Command;

impl<T> exec::Columns<T> for Command {}

impl<'query> exec::Mode<'query> for Command {
    type State = ();
    type Output = ();
    type Break = convert::Infallible;

    fn start(self, _: &crate::config::Config) -> Result<(), crate::Error> {
        Ok(())
    }

    fn row<P, A: Access>(
        _: &mut exec::Active<'_, '_, '_, P, A>,
        (): &mut Self::State,
    ) -> Result<ops::ControlFlow<Self::Break>, crate::Error> {
        Err(crate::Error::UnexpectedRows {
            expected: 0,
            minimum: 1,
        })
    }

    fn done((): Self::State) -> Result<Self::Output, crate::Error> {
        Ok(())
    }
}
