use crate::api::results::Row;
use crate::{Fiber, api::traits::Stream, reply::Error, schema, sql};
use dope_fiber::{dope, fiber};

pub(crate) struct Cursor<S, T, const ID: u8> {
    stream: Option<S>,
    row: Option<T>,
}

impl<S, T, const ID: u8> Cursor<S, T, ID> {
    pub(crate) fn new(stream: S) -> Self {
        Self {
            stream: Some(stream),
            row: None,
        }
    }
}

impl<'r, 'p, 'd, T: schema::Row, const ID: u8, S: Stream<'d, ID, Item = Row<'p, 'd, T>>>
    sql::Cursor<'r, 'd> for Cursor<S, Row<'p, 'd, T>, ID>
{
    type Row = T::View<'r>;
    type Error = Error<'d, ID>;
    fn next(&'r mut self) -> impl Fiber<'d, Output = Result<Option<Self::Row>, Self::Error>> {
        fiber!('d => async move {
            self.row = None;
            let stream = self.stream.as_mut().ok_or(crate::Error::Closed)?;
            stream.next().await.and_then(|next| {
                next.map(|row| super::sealed::lend(&mut self.row, row))
                    .transpose().map_err(Error::Decode)
            }).inspect_err(|_error| self.stream = None)
        })
    }

    fn finish(self) -> impl Fiber<'d, Output = Result<(), Self::Error>> {
        fiber!('d => async move {
            drop(self.row);
            let mut stream = self.stream.ok_or(crate::Error::Closed)?;
            while let Some(row) = stream.next().await? {
                row.validate().map_err(Error::Decode)?;
            }
            Ok(())
        })
    }
}
