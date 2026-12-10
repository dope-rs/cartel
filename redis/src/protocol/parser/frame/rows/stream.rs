use crate::{
    protocol::parser::{
        Span,
        frame::{
            self, Iter,
            rows::{
                Bulk, Children, Fault, Field, Position, Raw, Scan, Shape, Text, decode, group_iter,
                iter,
            },
        },
        storage::sealed::Tag,
    },
    value::{self, numeric::Numeric, reply},
};

#[doc(hidden)]
pub trait Stream {
    type Value<'a, 's: 'a, 'd: 's>;
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>>;
}

impl Stream for Bulk {
    type Value<'a, 's: 'a, 'd: 's> = &'a [u8];
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<&'a [u8], Fault<'a>> {
        match input.node.bulk() {
            Some(span) => Ok(input.reader.source.slice(span)),
            _ => Err(input.expected::<T>(reply::Expectation::Bulk)),
        }
    }
}

impl<C: Stream> Stream for Option<C> {
    type Value<'a, 's: 'a, 'd: 's> = Option<C::Value<'a, 's, 'd>>;
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        match input.node.tag() {
            Tag::Nil => Ok(None),
            _ => C::field::<T>(input).map(Some).map_err(|mut fault| {
                if let reply::Failure::Decode(reply::Decode::Expected { expected, .. }) = &mut fault
                {
                    *expected = expected.or_nil();
                }
                fault
            }),
        }
    }
}

impl<N: Numeric> Stream for N {
    type Value<'a, 's: 'a, 'd: 's> = N;
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(input: Field<'_, 'a, 's, 'd>) -> Result<N, Fault<'a>> {
        match input.node.tag() {
            Tag::Integer => N::integer(input.node.payload() as i64),
            Tag::Double => N::double(f64::from_bits(input.node.payload()))
                .ok_or_else(|| input.expected::<T>(N::EXPECTED)),
            Tag::Bulk | Tag::Status => {
                let bytes = input.reader.source.slice(Span(input.node.payload()));
                N::parse(bytes).map_err(|cause| N::failure(cause, bytes))
            }
            _ => Err(input.expected::<T>(N::EXPECTED)),
        }
    }
}

impl Stream for bool {
    type Value<'a, 's: 'a, 'd: 's> = bool;
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<bool, Fault<'a>> {
        match input.node.tag() {
            Tag::Integer | Tag::Boolean => Ok(input.node.payload() != 0),
            Tag::Ok => Ok(true),
            Tag::Nil => Ok(false),
            _ => Err(input.expected::<T>(reply::Expectation::Boolean)),
        }
    }
}

impl Stream for () {
    type Value<'a, 's: 'a, 'd: 's> = ();
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        Field { node, reader }: Field<'_, 'a, 's, 'd>,
    ) -> Result<(), Fault<'a>> {
        let span = if matches!(node.tag(), Tag::Error) {
            Span(node.payload())
        } else if let Some((span, left)) = reader.skip::<true>(node.children()) {
            if T::Start::STREAM {
                reader.skip::<false>(left);
            }
            span
        } else {
            return Ok(());
        };
        Err(reply::Failure::Server(reader.source.slice(span)))
    }
}

impl<const OK: bool> Stream for Text<OK> {
    type Value<'a, 's: 'a, 'd: 's> = &'a [u8];
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<&'a [u8], Fault<'a>> {
        match input.node.tag() {
            Tag::Bulk | Tag::Status => Ok(input.reader.source.slice(Span(input.node.payload()))),
            Tag::Ok if OK => Ok(b"OK"),
            _ => Err(input.expected::<T>(value::Text::<OK>::EXPECTED)),
        }
    }
}

impl Stream for Raw {
    type Value<'a, 's: 'a, 'd: 's> = value::Event<&'a [u8], Children<'a, 's, 'd>>;
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        Field { node, reader }: Field<'_, 'a, 's, 'd>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        let source = reader.source;
        if matches!(node.tag(), Tag::Error) {
            return Err(reply::Failure::Server(source.slice(Span(node.payload()))));
        }
        Ok(node
            .kind()
            .map(|span| source.slice(span), |len| children::<T>(reader, len)))
    }
}

fn children<'a, 's, 'd, T: Shape>(
    reader: &mut frame::Reader<'a, 's, 'd>,
    len: u32,
) -> Children<'a, 's, 'd> {
    let mut child = *reader;
    if !T::EMPTY {
        reader.skip::<false>(len);
        child.cursor.remaining -= reader.cursor.remaining;
    }
    Children {
        reader: child,
        len: len as usize,
    }
}

impl<const W: usize> Stream for frame::Bulk<W> {
    type Value<'a, 's: 'a, 'd: 's> = Iter<'a, 's, 'd, Self>;
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        group_iter::<T, W, Self>(input.reader, input.node)
    }
}
impl Stream for frame::Maybe {
    type Value<'a, 's: 'a, 'd: 's> = Iter<'a, 's, 'd, Self>;
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        group_iter::<T, 1, Self>(input.reader, input.node)
    }
}
impl Stream for Scan {
    type Value<'a, 's: 'a, 'd: 's> = (u64, Iter<'a, 's, 'd, frame::Bulk<1>>);
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        let (cursor, keys, []) = decode::<T::Start, (), 2, Self>(input.reader, input.node)
            .map_err(|fault| fault.project(input.reader.source))?;
        Ok((cursor, iter(input.reader.source, keys)))
    }
}
