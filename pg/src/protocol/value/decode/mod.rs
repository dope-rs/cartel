use crate::{
    Range,
    protocol::{
        Length, Reason, Text, Wire,
        value::{EMPTY, INCLUDED, UNBOUNDED},
    },
    schema::{
        Field, Row, Scalar,
        array::{self, Element as _},
    },
};
use std::{
    mem,
    ops::{self, Bound},
};

#[doc(hidden)]
pub mod plans;

const COUNT_BYTES: usize = size_of::<i16>();
const LENGTH_BYTES: usize = size_of::<i32>();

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

fn width<const N: usize>() -> Length {
    const { assert!(N <= u32::MAX as usize) };
    Length::from_u32(N as u32)
}

impl<'a> RowReader<'a> {
    pub(crate) const fn overhead<P: Row>() -> usize {
        use crate::schema::desc::Validate as _;
        COUNT_BYTES
            + P::Description::FORMATS.write(&mut [], 0) * LENGTH_BYTES
            + P::Description::FIXED_BYTES
    }

    pub(crate) fn for_row<P: Row>(bytes: Wire<'a>) -> Result<Self, crate::Error> {
        use crate::schema::desc::Validate as _;
        Self::new(
            bytes,
            const { P::Description::FORMATS.write(&mut [], 0) as u16 },
        )
    }

    fn complete<P: Row>(mut self) -> Result<P::View<'a>, crate::Error> {
        let fields = P::decode(&mut self)?;
        self.finish().map_err(crate::Error::Protocol)?;
        Ok(fields)
    }

    pub(crate) fn into_owned<P: Row>(mut self) -> Result<P, crate::Error> {
        let fields = P::decode_owned(&mut self)?;
        self.finish().map_err(crate::Error::Protocol)?;
        Ok(fields)
    }

    pub(crate) fn validate<P: Row>(mut self) -> Result<(), crate::Error> {
        use crate::schema::desc::Validate as _;
        P::Description::values(&mut self)?;
        self.finish().map_err(crate::Error::Protocol)
    }

    pub(crate) fn new(bytes: Wire<'a>, want: u16) -> Result<Self, crate::Error> {
        let Some((head, tail)) = bytes.split_array::<COUNT_BYTES>() else {
            return Err(crate::Error::Protocol(Reason::RowTruncated {
                actual: bytes.length(),
            }));
        };
        Self::check_count(*head, want)?;
        Ok(Self {
            buf: tail,
            columns: 0..want,
        })
    }

    fn check_count(head: [u8; COUNT_BYTES], want: u16) -> Result<(), crate::Error> {
        let count = i16::from_be_bytes(head);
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
        Ok(())
    }

    pub(crate) fn nullable(bytes: Wire<'a>) -> Result<Option<Self>, crate::Error> {
        let mut reader = Self::new(bytes, 1)?;
        if let Some((head, tail)) = reader.buf.split_array::<LENGTH_BYTES>()
            && *head == [u8::MAX; LENGTH_BYTES]
        {
            reader.buf = tail;
            reader.columns.start = 1;
            reader.finish().map_err(crate::Error::Protocol)?;
            return Ok(None);
        }
        Ok(Some(reader))
    }

    pub(crate) fn finish(self) -> Result<(), Reason> {
        if !self.columns.is_empty() {
            return Err(Reason::RowUnread {
                remaining: self.columns.end - self.columns.start,
            });
        }
        no_trailing(self.buf)
    }

    fn read_header(&self) -> Result<(&'a [u8; LENGTH_BYTES], Wire<'a>), Reason> {
        self.buf.split_array().ok_or_else(|| Reason::ColumnLength {
            column: self.columns.start,
            actual: self.buf.length(),
        })
    }

    pub(crate) fn read<T: Field>(&mut self) -> Result<T::View<'a>, Reason> {
        if self.columns.is_empty() {
            return Err(Reason::RowDecoderColumns {
                declared: self.columns.end,
            });
        }
        let index = self.columns.start;
        if const { T::FIXED_BYTES != 0 && T::FIXED_BYTES <= i32::MAX as usize }
            && let Some((head, tail)) = self.buf.split_array::<LENGTH_BYTES>()
            && let Some((buf, rest)) = tail.split_at(T::FIXED_BYTES)
        {
            self.columns.start += 1;
            if *head != const { (T::FIXED_BYTES as i32).to_be_bytes() } {
                return Self::read_len::<T>(&mut self.buf, tail, index, i32::from_be_bytes(*head));
            }
            self.buf = rest;
            return T::read(Column { buf, index });
        }
        let (head, tail) = self.read_header()?;
        self.columns.start += 1;
        Self::read_len::<T>(&mut self.buf, tail, index, i32::from_be_bytes(*head))
    }

    #[cold]
    fn tail_err<T: Field>(tail: Wire<'a>, index: u16, length: i32) -> Result<T::View<'a>, Reason> {
        let mut rest = tail;
        let value = Self::read_len::<T>(&mut rest, tail, index, length)?;
        no_trailing(rest)?;
        Ok(value)
    }

    fn read_len<T: Field>(
        bytes: &mut Wire<'a>,
        tail: Wire<'a>,
        index: u16,
        length: i32,
    ) -> Result<T::View<'a>, Reason> {
        if (usize::BITS >= i32::BITS || length >= 0)
            && let Some((buf, rest)) = tail.split_at(length as usize)
        {
            *bytes = rest;
            return T::read(Column { buf, index });
        }
        *bytes = tail;
        match length {
            -1 => T::null(index),
            ..0 => Err(Reason::NegativeColumnLength {
                column: index,
                actual: length,
            }),
            _ => Err(column_bytes(index, tail, length.cast_unsigned())),
        }
    }
}

fn no_trailing(buf: Wire<'_>) -> Result<(), Reason> {
    if buf.is_empty() {
        Ok(())
    } else {
        Err(Reason::RowTrailing {
            actual: buf.length(),
        })
    }
}

fn column_bytes(column: u16, tail: Wire<'_>, required: u32) -> Reason {
    Reason::ColumnBytes {
        column,
        actual: tail.length(),
        required: Length::from_u32(required),
    }
}

pub(super) trait Number<const N: usize> {
    fn decode(bytes: [u8; N]) -> Self;
}

impl Number<4> for i32 {
    fn decode(bytes: [u8; 4]) -> Self {
        Self::from_be_bytes(bytes)
    }
}

impl Number<8> for i64 {
    fn decode(bytes: [u8; 8]) -> Self {
        Self::from_be_bytes(bytes)
    }
}

impl<'row> Column<'row> {
    pub(super) fn range<T: Number<N>, const N: usize>(mut self) -> Result<Range<T>, Reason> {
        let length = self.buf.length();
        let [flags] = self.take_fixed::<1, false>()?;
        let value = if flags == EMPTY {
            Range::Empty
        } else {
            let both = INCLUDED | UNBOUNDED;
            if flags & !(both | both << 1) != 0
                || flags & both == both
                || (flags >> 1) & both == both
            {
                return Err(Reason::RangeFlags {
                    column: self.index,
                    actual: flags,
                });
            }
            let mut bound = |upper: bool| {
                let side = flags >> u8::from(upper);
                if side & UNBOUNDED != 0 {
                    return Ok(Bound::Unbounded);
                }
                let actual = i32::from_be_bytes(self.take_fixed::<4, false>()?);
                if actual != N as i32 {
                    return Err(Reason::RangeBoundWidth {
                        column: self.index,
                        upper,
                        actual,
                        expected: N as u8,
                    });
                }
                let value = T::decode(self.take_fixed::<N, false>()?);
                Ok(if side & INCLUDED != 0 {
                    Bound::Included(value)
                } else {
                    Bound::Excluded(value)
                })
            };
            Range::Bounds(bound(false)?, bound(true)?)
        };
        if !self.buf.is_empty() {
            return Err(Reason::ColumnWidth {
                column: self.index,
                actual: length,
                expected: Length::from_u32(length.get() - self.buf.length().get()),
            });
        }
        Ok(value)
    }

    pub(crate) fn fixed<const N: usize>(self) -> Result<&'row [u8; N], Reason> {
        if let Ok(bytes) = self.buf.as_slice().try_into() {
            return Ok(bytes);
        }
        Err(Reason::ColumnWidth {
            column: self.index,
            actual: self.buf.length(),
            expected: width::<N>(),
        })
    }

    pub(crate) fn read_bool(self) -> Result<bool, Reason> {
        let column = self.index;
        match *self.fixed::<{ <bool as Scalar>::WIDTH }>()? {
            [0] => Ok(false),
            [1] => Ok(true),
            [actual] => Err(Reason::Bool { column, actual }),
        }
    }

    fn take_fixed<const N: usize, const ARRAY_HEADER: bool>(&mut self) -> Result<[u8; N], Reason> {
        let Some((head, tail)) = self.buf.split_array::<N>() else {
            let column = self.index;
            let actual = self.buf.length();
            let required = width::<N>();
            return Err(if ARRAY_HEADER {
                Reason::ArrayHeader {
                    column,
                    actual,
                    required,
                }
            } else {
                Reason::ColumnBytes {
                    column,
                    actual,
                    required,
                }
            });
        };
        self.buf = tail;
        Ok(*head)
    }

    pub(crate) fn array<T: array::Kind>(
        mut self,
    ) -> Result<array::Array<'row, T::View<'row>>, Reason> {
        let [a, b, c, d, e, f, g, h, i, j, k, l] = self.take_fixed::<12, true>()?;
        let ndim = i32::from_be_bytes([a, b, c, d]);
        let nulls = i32::from_be_bytes([e, f, g, h]);
        let oid = u32::from_be_bytes([i, j, k, l]);
        match T::ELEMENT {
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
        if nulls.cast_unsigned() > u32::from(T::View::<'row>::NULL.is_ok()) {
            return Err(Reason::ArrayNulls {
                column: self.index,
                actual: nulls,
            });
        }
        if ndim == 0 {
            return Ok(array::Array::new(self.buf, 0));
        }
        if ndim != 1 {
            return Err(Reason::ArrayDimensions {
                column: self.index,
                actual: ndim,
            });
        }
        let [a, b, c, d, _, _, _, _] = self.take_fixed::<8, true>()?;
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
        Ok(array::Array::new(self.buf, dim as usize))
    }

    pub(crate) fn bytes(self) -> &'row [u8] {
        self.buf.as_slice()
    }

    pub(crate) fn text(self) -> Result<Text<'row>, Reason> {
        match self.buf.try_text() {
            Ok(value) => Ok(value),
            Err(error) => Err(Reason::TextUtf8 {
                column: self.index,
                valid: error.valid,
                error: error.error,
            }),
        }
    }

    pub(crate) fn json(self) -> Result<Text<'row>, Reason> {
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
            Ok(value) => Ok(value),
            Err(error) => Err(Reason::JsonUtf8 {
                column: self.index,
                valid: error.valid,
                error: error.error,
            }),
        }
    }
}

const _: () = assert!(mem::size_of::<RowReader<'_>>() == 3 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Column<'_>>() == 3 * mem::size_of::<usize>());
