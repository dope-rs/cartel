use crate::api::results::Row;
use crate::{Fiber, api::traits::Stream, reply::Error, schema, sql};
use dope_fiber::fiber;
use o3::mem::{self, slot::Lend};

pub(crate) struct Cursor<S, T, const ID: u8> {
    stream: Option<S>,
    row: mem::raw::Storage<T>,
}

impl<S, T, const ID: u8> Cursor<S, T, ID> {
    pub(crate) fn new(stream: S) -> Self {
        Self {
            stream: Some(stream),
            row: mem::raw::Storage::new(()),
        }
    }
}

impl<'p, 'd, S, T: schema::Row, const ID: u8> Lend<Row<'p, 'd, T>>
    for Cursor<S, Row<'p, 'd, T>, ID>
{
    type View<'a>
        = T::View<'a>
    where
        Row<'p, 'd, T>: 'a;
    type Error = Error<'d, ID>;

    fn try_view<'a>(row: &'a Row<'p, 'd, T>) -> Result<Self::View<'a>, Self::Error> {
        row.decode().map_err(Error::Decode)
    }
}

impl<'r, 'p, 'd, T: schema::Row, const ID: u8, S: Stream<'d, ID, Item = Row<'p, 'd, T>>>
    sql::Cursor<'r, 'd> for Cursor<S, Row<'p, 'd, T>, ID>
{
    type Row = T::View<'r>;
    type Error = Error<'d, ID>;
    fn next(&'r mut self) -> impl Fiber<'d, Output = Result<Option<Self::Row>, Self::Error>> {
        fiber!('d => async move {
            self.row = mem::raw::Storage::new(());
            let stream = self.stream.as_mut().ok_or(crate::Error::Closed)?;
            let failure = match stream.next().await {
                Ok(Some(row)) => match Self::try_lend(self.row.insert(row)) {
                    Ok(view) => return Ok(Some(view)),
                    Err(error) => error,
                },
                Ok(None) => return Ok(None),
                Err(error) => error,
            };
            self.stream = None;
            Err(failure)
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
