use crate::{
    Error,
    port::replies,
    protocol::value::decode::RowReader,
    schema::{Field, Row},
};
use cartel_core::Bytes;
mod sealed;
pub(crate) use sealed::value::Value;

/// A typed projection owning its selected reply fields.
pub trait Retain: Row {
    type Retained<'p, 'd: 'p>;
    fn retain<'p, 'd: 'p>(reader: &mut Reader<'_, 'p, 'd>)
    -> Result<Self::Retained<'p, 'd>, Error>;
}

pub struct Reader<'r, 'p, 'd> {
    reader: RowReader<'r>,
    source: &'r Bytes<'p, 'd>,
}

impl<'r, 'p, 'd: 'p> Reader<'r, 'p, 'd> {
    pub(crate) fn for_row<T: Retain>(
        source: &'r replies::Row<Bytes<'p, 'd>>,
    ) -> Result<Self, Error> {
        Ok(Self {
            reader: RowReader::for_row::<T>(source.into())?,
            source: source.bytes(),
        })
    }

    pub(crate) fn nullable(source: &'r replies::Row<Bytes<'p, 'd>>) -> Result<Option<Self>, Error> {
        Ok(RowReader::nullable(source.into())?.map(|reader| Self {
            reader,
            source: source.bytes(),
        }))
    }

    pub(crate) fn decode<T: Retain>(mut self) -> Result<T::Retained<'p, 'd>, Error> {
        let fields = T::retain(&mut self)?;
        self.reader.finish().map_err(Error::Protocol)?;
        Ok(fields)
    }
}

pub struct Input<'r, 'p, 'd, V> {
    value: V,
    source: &'r Bytes<'p, 'd>,
}

pub trait Store<T: Field> {
    type Output<'p, 'd: 'p>;
    fn keep<'r, 'p, 'd: 'p>(
        input: Input<'r, 'p, 'd, T::View<'r>>,
    ) -> Result<Self::Output<'p, 'd>, Error>;
}

impl<T: Field> Retain for T {
    type Retained<'p, 'd: 'p> = <T::Storage as Store<T>>::Output<'p, 'd>;

    fn retain<'p, 'd: 'p>(
        reader: &mut Reader<'_, 'p, 'd>,
    ) -> Result<Self::Retained<'p, 'd>, Error> {
        T::Storage::keep(Input {
            value: T::decode(&mut reader.reader)?,
            source: reader.source,
        })
    }
}

pub enum Owned {}
pub enum Optional {}

impl<T: Field> Store<T> for Owned {
    type Output<'p, 'd: 'p> = T;
    fn keep<'r, 'p, 'd: 'p>(input: Input<'r, 'p, 'd, T::View<'r>>) -> Result<T, Error> {
        T::into_owned(input.value)
    }
}

impl<T: Field<Null = ()>> Store<Option<T>> for Optional {
    type Output<'p, 'd: 'p> = Option<<T as Retain>::Retained<'p, 'd>>;
    fn keep<'r, 'p, 'd: 'p>(
        input: Input<'r, 'p, 'd, Option<T::View<'r>>>,
    ) -> Result<Self::Output<'p, 'd>, Error> {
        input
            .value
            .map(|value| {
                T::Storage::keep(Input {
                    value,
                    source: input.source,
                })
            })
            .transpose()
    }
}

pub(crate) fn keep_text<'r, 'p, 'd: 'p, T: From<Value<cartel_core::Text<'p, 'd>>>>(
    input: Input<'r, 'p, 'd, &'r str>,
) -> Result<T, Error> {
    Ok(T::from(Value::project(input)?))
}
