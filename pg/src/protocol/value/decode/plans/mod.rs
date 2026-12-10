use crate::{
    Error,
    protocol::{
        Wire,
        value::decode::{COUNT_BYTES, Column, LENGTH_BYTES, RowReader},
    },
    schema::{Field, Row},
};
mod sealed;
pub(crate) use sealed::Sealed;

type Views<'a, A, B> = (<A as Row>::View<'a>, <B as Row>::View<'a>);

pub trait Decoder<R: Row>: Sealed {
    type Raw: WireDecoder<R>;
    type With<B: Row>: WireDecoder<(R, B)>;
    type After<A: Field>: WireDecoder<(A, R)>;

    fn view<'a>(reader: RowReader<'a>) -> Result<R::View<'a>, Error>;
}

pub trait WireDecoder<R: Row>: Sealed {
    fn read<'a>(bytes: Wire<'a>) -> Result<R::View<'a>, Error>;
}

pub enum Leaf {}
pub enum Pair {}
pub enum Map {}
pub enum Fixed {}

impl Sealed for Leaf {}
impl Sealed for Pair {}
impl Sealed for Map {}
impl Sealed for Fixed {}

pub trait Shape: Row<Description = <Self::Parts as Row>::Description> {
    type Parts: Row;
    fn project<'a>(parts: <Self::Parts as Row>::View<'a>) -> Self::View<'a>;
}

impl<R: Row> WireDecoder<R> for () {
    fn read<'a>(bytes: Wire<'a>) -> Result<R::View<'a>, Error> {
        R::Decoder::view(RowReader::for_row::<R>(bytes)?)
    }
}

impl<R: Row> Decoder<R> for () {
    type Raw = ();
    type With<B: Row> = ();
    type After<A: Field> = ();

    fn view<'a>(reader: RowReader<'a>) -> Result<R::View<'a>, Error> {
        reader.complete::<R>()
    }
}

impl<R: Field> Decoder<R> for Leaf {
    type Raw = ();
    type With<B: Row> = <B::Decoder as Decoder<B>>::After<R>;
    type After<A: Field> = Fixed;

    fn view<'a>(reader: RowReader<'a>) -> Result<R::View<'a>, Error> {
        if reader.columns.end - reader.columns.start != 1 {
            return reader.complete::<R>();
        }
        let (head, tail) = reader.read_header().map_err(Error::Protocol)?;
        last::<R>(tail, reader.columns.start, i32::from_be_bytes(*head))
    }
}

impl<A: Row, B: Row> Decoder<(A, B)> for Pair {
    type Raw = <A::Decoder as Decoder<A>>::With<B>;
    type With<T: Row> = ();
    type After<T: Field> = ();

    fn view<'a>(mut reader: RowReader<'a>) -> Result<Views<'a, A, B>, Error> {
        let first = A::decode(&mut reader)?;
        Ok((first, B::Decoder::view(reader)?))
    }
}

impl<R: Shape> Decoder<R> for Map {
    type Raw = Self;
    type With<B: Row> = ();
    type After<A: Field> = ();

    fn view<'a>(reader: RowReader<'a>) -> Result<R::View<'a>, Error> {
        Ok(R::project(<R::Parts as Row>::Decoder::view(reader)?))
    }
}

impl<R: Shape> WireDecoder<R> for Map {
    fn read<'a>(bytes: Wire<'a>) -> Result<R::View<'a>, Error> {
        type Raw<R> = <<R as Row>::Decoder as Decoder<R>>::Raw;
        Ok(R::project(Raw::<R::Parts>::read(bytes)?))
    }
}

impl<A: Field, B: Field> WireDecoder<(A, B)> for Fixed {
    fn read<'a>(bytes: Wire<'a>) -> Result<Views<'a, A, B>, Error> {
        if const { A::FIXED_BYTES == 0 || A::FIXED_BYTES > i32::MAX as usize } {
            return <Pair as Decoder<(A, B)>>::view(RowReader::for_row::<(A, B)>(bytes)?);
        }
        if let Some((count, cols)) = bytes.split_array::<COUNT_BYTES>()
            && let Some((head, tail)) = cols.split_array::<LENGTH_BYTES>()
            && let Some((buf, rest)) = tail.split_at(A::FIXED_BYTES)
            && let Some((next, end)) = rest.split_array::<LENGTH_BYTES>()
        {
            RowReader::check_count(*count, 2)?;
            let length = i32::from_be_bytes(*head);
            if length != const { A::FIXED_BYTES as i32 } {
                return wrong_width::<A, B>(tail, length);
            }
            let value = A::read(Column { buf, index: 0 }).map_err(Error::Protocol)?;
            return Ok((value, last::<B>(end, 1, i32::from_be_bytes(*next))?));
        }
        short::<A, B>(bytes)
    }
}

#[cold]
fn short<'a, A: Field, B: Field>(bytes: Wire<'a>) -> Result<Views<'a, A, B>, Error> {
    <Pair as Decoder<(A, B)>>::view(RowReader::for_row::<(A, B)>(bytes)?)
}

#[cold]
fn wrong_width<'a, A: Field, B: Field>(
    tail: Wire<'a>,
    length: i32,
) -> Result<Views<'a, A, B>, Error> {
    let mut buf = tail;
    let value = RowReader::read_len::<A>(&mut buf, tail, 0, length).map_err(Error::Protocol)?;
    let reader = RowReader { buf, columns: 1..2 };
    Ok((value, <Leaf as Decoder<B>>::view(reader)?))
}

fn last<'a, T: Field>(tail: Wire<'a>, index: u16, length: i32) -> Result<T::View<'a>, Error> {
    if (usize::BITS >= i32::BITS || length >= 0) && tail.len() == length as usize {
        return T::read(Column { buf: tail, index }).map_err(Error::Protocol);
    }
    RowReader::tail_err::<T>(tail, index, length).map_err(Error::Protocol)
}
