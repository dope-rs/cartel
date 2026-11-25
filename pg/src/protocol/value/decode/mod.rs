use crate::{
    protocol::{Length, Reason, Wire},
    schema::{Field, Project, Row, array},
};
use std::ops;

pub mod checked;

pub struct RowReader<'a> {
    buf: Wire<'a>,
    columns: ops::Range<u16>,
}

pub struct Column<'a> {
    buf: Wire<'a>,
    index: u16,
}

#[derive(Clone, Copy)]
pub(crate) enum ArrayElement {
    Exact(u32),
    String,
}

fn width<const N: usize>() -> Result<Length, Reason> {
    u32::try_from(N)
        .map(Length::from_u32)
        .map_err(|_| Reason::RequiredLength { required: N })
}

impl<'a> RowReader<'a> {
    pub(crate) fn for_row<P: Project>(bytes: Wire<'a>) -> Result<Self, crate::Error> {
        use crate::schema::desc::Validate as _;
        // Query admission matched this field count to the declared PostgreSQL Int16.
        Self::new(
            bytes,
            const { crate::schema::Description::<P>::FORMATS.write(&mut [], 0) as u16 },
        )
    }

    #[inline(always)]
    pub(crate) fn project<P: Project>(&mut self) -> Result<P::View<'a>, crate::Error> {
        Ok(P::project(P::Fields::decode(self)?))
    }

    #[inline(always)]
    pub(crate) fn project_owned<P: Project>(&mut self) -> Result<P, crate::Error> {
        Ok(P::from_fields(P::Fields::decode_owned(self)?))
    }

    #[inline(always)]
    pub(crate) fn view<P: Project>(mut self) -> Result<P::View<'a>, crate::Error> {
        let fields = self.project::<P>()?;
        self.finish()?;
        Ok(fields)
    }

    pub(crate) fn into_owned<P: Project>(mut self) -> Result<P, crate::Error> {
        let fields = self.project_owned::<P>()?;
        self.finish()?;
        Ok(fields)
    }

    #[inline]
    pub(crate) fn new(bytes: Wire<'a>, want: u16) -> Result<Self, crate::Error> {
        let Some((head, tail)) = bytes.split_array::<2>() else {
            return Err(crate::Error::Protocol(Reason::RowTruncated {
                actual: bytes.length(),
            }));
        };
        let count = i16::from_be_bytes(*head);
        if i32::from(count) != i32::from(want) {
            return Err(crate::Error::Protocol(if count < 0 {
                Reason::NegativeColumnCount { actual: count }
            } else {
                Reason::ColumnCount {
                    actual: count as u16,
                    expected: want,
                }
            }));
        }
        Ok(Self {
            buf: tail,
            columns: 0..want,
        })
    }

    pub(crate) fn nullable(bytes: Wire<'a>) -> Result<Option<Self>, crate::Error> {
        let mut reader = Self::new(bytes, 1)?;
        if let Some((head, tail)) = reader.buf.split_array::<4>()
            && *head == [u8::MAX; 4]
        {
            reader.buf = tail;
            reader.columns.start = 1;
            reader.finish()?;
            return Ok(None);
        }
        Ok(Some(reader))
    }

    pub(crate) fn finish(self) -> Result<(), crate::Error> {
        if !self.columns.is_empty() {
            return Err(crate::Error::Protocol(Reason::RowUnread {
                remaining: self.columns.end - self.columns.start,
            }));
        }
        if !self.buf.is_empty() {
            return Err(crate::Error::Protocol(Reason::RowTrailing {
                actual: self.buf.length(),
            }));
        }
        Ok(())
    }

    #[inline]
    fn column(&mut self) -> Result<(u16, Option<Wire<'a>>), Reason> {
        let index = self.columns.start;
        if self.columns.is_empty() {
            return Err(Reason::RowDecoderColumns {
                declared: self.columns.end,
            });
        }
        let Some((head, tail)) = self.buf.split_array::<4>() else {
            return Err(Reason::ColumnLength {
                column: index,
                actual: self.buf.length(),
            });
        };
        self.buf = tail;
        self.columns.start += 1;
        let length = i32::from_be_bytes(*head);
        let Ok(n) = u32::try_from(length) else {
            return if length == -1 {
                Ok((index, None))
            } else {
                Err(Reason::NegativeColumnLength {
                    column: index,
                    actual: length,
                })
            };
        };
        let Some((buf, remaining)) = tail.split_at(n as usize) else {
            return Err(Reason::ColumnBytes {
                column: index,
                actual: tail.length(),
                required: Length::from_u32(n),
            });
        };
        self.buf = remaining;
        Ok((index, Some(buf)))
    }
}

impl<T: Field> Row for T {
    type Description = Self;
    type View<'row> = T::View<'row>;

    #[inline(always)]
    fn decode<'row>(reader: &mut RowReader<'row>) -> Result<T::View<'row>, crate::Error> {
        let (index, bytes) = reader.column().map_err(crate::Error::Protocol)?;
        match bytes {
            Some(buf) => T::read(Column { buf, index }),
            None => T::null(index),
        }
        .map_err(crate::Error::Protocol)
    }

    #[inline(always)]
    fn decode_owned(reader: &mut RowReader<'_>) -> Result<Self, crate::Error> {
        T::into_owned(T::decode(reader)?)
    }
}

impl<'row> Column<'row> {
    #[inline(always)]
    pub(crate) fn fixed<const N: usize>(self) -> Result<&'row [u8; N], Reason> {
        if let Ok(bytes) = self.buf.as_slice().try_into() {
            return Ok(bytes);
        }
        Err(Reason::ColumnWidth {
            column: self.index,
            actual: self.buf.length(),
            expected: width::<N>()?,
        })
    }

    #[inline]
    pub(crate) fn read_bool(self) -> Result<bool, Reason> {
        let column = self.index;
        match *self.fixed::<1>()? {
            [0] => Ok(false),
            [1] => Ok(true),
            [actual] => Err(Reason::Bool { column, actual }),
        }
    }

    fn take_fixed<const N: usize>(&mut self) -> Result<[u8; N], Reason> {
        let Some((head, tail)) = self.buf.split_array::<N>() else {
            return Err(Reason::ArrayHeader {
                column: self.index,
                actual: self.buf.length(),
                required: width::<N>()?,
            });
        };
        self.buf = tail;
        Ok(*head)
    }

    #[inline]
    fn array_header(&mut self, want: ArrayElement) -> Result<usize, Reason> {
        let [a, b, c, d, e, f, g, h, i, j, k, l] = self.take_fixed::<12>()?;
        let ndim = i32::from_be_bytes([a, b, c, d]);
        let nulls = i32::from_be_bytes([e, f, g, h]);
        let oid = u32::from_be_bytes([i, j, k, l]);
        match want {
            ArrayElement::Exact(want) if oid != want => {
                return Err(Reason::ArrayOid {
                    column: self.index,
                    actual: oid,
                    expected: want,
                });
            }
            ArrayElement::String if !matches!(oid, 19 | 25 | 1042 | 1043) => {
                return Err(Reason::ArrayTextOid {
                    column: self.index,
                    actual: oid,
                });
            }
            ArrayElement::Exact(_) | ArrayElement::String => {}
        }
        if nulls != 0 {
            return Err(Reason::ArrayNulls {
                column: self.index,
                actual: nulls,
            });
        }
        if ndim == 0 {
            return Ok(0);
        }
        if ndim != 1 {
            return Err(Reason::ArrayDimensions {
                column: self.index,
                actual: ndim,
            });
        }
        let [a, b, c, d, _, _, _, _] = self.take_fixed::<8>()?;
        let dim = i32::from_be_bytes([a, b, c, d]);
        if dim < 0 {
            return Err(Reason::NegativeArrayDimension {
                column: self.index,
                actual: dim,
            });
        }
        let dim = dim as u32;
        if dim as usize > self.buf.len() / 4 {
            return Err(Reason::ArrayPayload {
                column: self.index,
                elements: dim,
                actual: self.buf.length(),
            });
        }
        Ok(dim as usize)
    }

    pub(crate) fn array<T: array::Element<'row>>(
        mut self,
        want: ArrayElement,
    ) -> Result<array::Array<'row, T>, Reason> {
        let len = self.array_header(want)?;
        Ok(array::Array::new(self.buf, len))
    }

    pub(crate) fn bytes(self) -> &'row [u8] {
        self.buf.as_slice()
    }

    #[inline]
    pub(crate) fn text(self) -> Result<&'row str, Reason> {
        match self.buf.try_text() {
            Ok(value) => Ok(value.as_str()),
            Err(error) => Err(Reason::TextUtf8 {
                column: self.index,
                valid: error.valid,
                error: error.error,
            }),
        }
    }

    #[inline]
    pub(crate) fn json(self) -> Result<&'row str, Reason> {
        let Some((version, value)) = self.buf.split_first() else {
            return Err(Reason::JsonTruncated {
                column: self.index,
                actual: Length::from_u32(0),
            });
        };
        if version != 0x01 {
            return Err(Reason::JsonVersion {
                column: self.index,
                actual: version,
            });
        }
        match value.try_text() {
            Ok(value) => Ok(value.as_str()),
            Err(error) => Err(Reason::JsonUtf8 {
                column: self.index,
                valid: error.valid,
                error: error.error,
            }),
        }
    }
}

const _: () = assert!(std::mem::size_of::<RowReader<'_>>() == 3 * std::mem::size_of::<usize>());
const _: () = assert!(std::mem::size_of::<Column<'_>>() == 3 * std::mem::size_of::<usize>());
