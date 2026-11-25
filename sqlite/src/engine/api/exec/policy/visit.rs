use crate::{api, catalogs, row};
use api::{exec, stmt::access::Access};
use exec::rows;
use std::ops;

impl<'query, R, Q, V> exec::Mode<'query> for exec::Rows<R, Q, V>
where
    R: row::raw::Decode,
    Q: catalogs::TypedQuery,
    V: for<'row> FnMut(R::Borrowed<'row>) -> ops::ControlFlow<()>,
{
    type State = rows::Scan<V>;
    type Output = ();
    type Break = ();

    fn start(self, config: &crate::config::Config) -> Result<Self::State, crate::Error> {
        let (remaining, bytes) = rows::limits(config);
        Ok((self.0, remaining, bytes))
    }

    fn row<P, A: Access>(
        active: &mut exec::Active<'_, '_, '_, P, A>,
        (visit, remaining, bytes): &mut Self::State,
    ) -> Result<ops::ControlFlow<()>, crate::Error> {
        let mut reader = rows::reader::<R, _, _>(active, remaining, *bytes)?;
        Ok(visit(R::borrow(&mut reader)?))
    }

    fn done(_: Self::State) -> Result<(), crate::Error> {
        Ok(())
    }
}
