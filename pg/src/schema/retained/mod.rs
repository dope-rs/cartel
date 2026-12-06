use crate::{
    Error,
    protocol::value::decode::RowReader,
    schema::{Field, Nullable, Row},
};
use cartel_core::Bytes;
use o3::base::marker::ThreadBound;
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
    pub(crate) fn decode<T: Retain>(
        reader: RowReader<'r>,
        source: &'r Bytes<'p, 'd>,
    ) -> Result<T::Retained<'p, 'd>, Error> {
        let mut reader = Self { reader, source };
        let fields = T::retain(&mut reader)?;
        reader.reader.finish()?;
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

impl<T: Field + Nullable> Store<Option<T>> for Optional {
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

pub(crate) fn keep_text<'r, 'p, 'd: 'p, T: From<Value<Bytes<'p, 'd>>>>(
    input: Input<'r, 'p, 'd, &'r str>,
) -> Result<T, Error> {
    let bytes = sealed::project(input)?;
    Ok(T::from(Value((bytes, ThreadBound::NEW))))
}
