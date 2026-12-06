use crate::{
    protocol::parser::{
        Kind,
        frame::{
            self, Iter, groups,
            rows::{
                Bulk, Bulks, Children, Fault, Field, Layout, Position, Raw, Scan, Shape, Text,
                iter, skip,
            },
        },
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
        match input.event {
            Kind::Bulk(span) => Ok(input.reader.source.slice(span)),
            _ => Err(input.expected::<T>(reply::Expectation::Bulk)),
        }
    }
}

impl<C: Stream> Stream for Option<C> {
    type Value<'a, 's: 'a, 'd: 's> = Option<C::Value<'a, 's, 'd>>;
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        match input.event {
            Kind::Nil => Ok(None),
            _ => C::field::<T>(input).map(Some).map_err(|mut fault| {
                if let reply::Failure::Decode(reply::Decode::Expected { expected, .. }) = &mut fault
                {
                    *expected = match *expected {
                        reply::Expectation::Bulk => reply::Expectation::BulkOrNil,
                        reply::Expectation::Integer => reply::Expectation::IntegerOrNil,
                        reply::Expectation::Float => reply::Expectation::FloatOrNil,
                        other => other,
                    };
                }
                fault
            }),
        }
    }
}

impl<N: Numeric> Stream for N {
    type Value<'a, 's: 'a, 'd: 's> = N;
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(input: Field<'_, 'a, 's, 'd>) -> Result<N, Fault<'a>> {
        match input.event {
            Kind::Integer(n) => N::integer(n),
            Kind::Bulk(span) | Kind::Status(span) => {
                let bytes = input.reader.source.slice(span);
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
        match input.event {
            Kind::Integer(v) => Ok(v != 0),
            Kind::Ok => Ok(true),
            Kind::Nil => Ok(false),
            _ => Err(input.expected::<T>(reply::Expectation::Boolean)),
        }
    }
}

impl Stream for () {
    type Value<'a, 's: 'a, 'd: 's> = ();
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        Field { event, reader }: Field<'_, 'a, 's, 'd>,
    ) -> Result<(), Fault<'a>> {
        let span = match event {
            Kind::Error(span) => span,
            Kind::Array(len) if let Some((span, left)) = skip::<true>(reader, len) => {
                if T::Start::STREAM {
                    skip::<false>(reader, left);
                }
                span
            }
            _ => return Ok(()),
        };
        Err(reply::Failure::Server(reader.source.slice(span)))
    }
}

impl<const OK: bool> Stream for Text<OK> {
    type Value<'a, 's: 'a, 'd: 's> = &'a [u8];
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<&'a [u8], Fault<'a>> {
        match input.event {
            Kind::Bulk(span) | Kind::Status(span) => Ok(input.reader.source.slice(span)),
            Kind::Ok if OK => Ok(b"OK"),
            _ => Err(input.expected::<T>(if OK {
                reply::Expectation::Status
            } else {
                reply::Expectation::TypeName
            })),
        }
    }
}

impl Stream for Raw {
    type Value<'a, 's: 'a, 'd: 's> = value::Event<&'a [u8], Children<'a, 's, 'd>>;
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        Field { event, reader }: Field<'_, 'a, 's, 'd>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        Ok(match event {
            Kind::Ok => value::Event::Ok,
            Kind::Nil => value::Event::Nil,
            Kind::Bulk(span) => value::Event::Bulk(reader.source.slice(span)),
            Kind::Status(span) => value::Event::Status(reader.source.slice(span)),
            Kind::Integer(v) => value::Event::Integer(v),
            Kind::Error(span) => return Err(reply::Failure::Server(reader.source.slice(span))),
            Kind::Array(len) => {
                let mut child = *reader;
                if !T::EMPTY {
                    skip::<false>(reader, len);
                    child.cursor.remaining -= reader.cursor.remaining;
                }
                value::Event::Array(Children {
                    reader: child,
                    len: len as usize,
                })
            }
        })
    }
}

impl<const W: usize, const OPTIONAL: bool> Stream for Bulks<W, OPTIONAL>
where
    Self: Layout,
    <Self as Layout>::Item: groups::Shape<W>,
{
    type Value<'a, 's: 'a, 'd: 's> = Iter<'a, 's, 'd, <Self as Layout>::Item>;
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        let source = input.reader.source;
        input
            .members::<T, W, <Self as Layout>::Item>()
            .map(|cursor| iter(source, cursor))
    }
}
impl Stream for Scan {
    type Value<'a, 's: 'a, 'd: 's> = (u64, Iter<'a, 's, 'd, frame::Bulk<1>>);
    fn field<'a, 's: 'a, 'd: 's, T: Shape>(
        input: Field<'_, 'a, 's, 'd>,
    ) -> Result<Self::Value<'a, 's, 'd>, Fault<'a>> {
        let source = input.reader.source;
        input
            .members::<T, 2, Scan>()
            .map(|(cursor, keys)| (cursor, iter(source, keys)))
    }
}
