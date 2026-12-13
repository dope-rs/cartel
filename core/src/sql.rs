use dope_fiber::task::Fiber;
use std::marker::PhantomData;

pub trait Table {
    const TABLE: &'static str;
    const PRIMARY_KEY: &'static str = "";
}

#[doc(hidden)]
pub trait Column<const I: usize> {
    type Value;
}

#[doc(hidden)]
pub struct Ordinal {
    digits: [u8; usize::MAX.ilog10() as usize + 1],
    start: usize,
}

impl Ordinal {
    pub const fn try_at((prior, width, index): (usize, usize, usize)) -> Result<Self, LengthError> {
        if index >= width {
            return Err(LengthError::Missing { index, width });
        }
        let offset = index + 1;
        let Some(mut number) = prior.checked_add(offset) else {
            return Err(LengthError::Overflow {
                current: prior,
                additional: offset,
            });
        };
        let mut digits = [0; usize::MAX.ilog10() as usize + 1];
        let mut start = digits.len();
        while number != 0 {
            start -= 1;
            digits[start] = b'0' + (number % 10) as u8;
            number /= 10;
        }
        Ok(Self { digits, start })
    }

    pub const fn as_bytes(&self) -> &[u8] {
        self.digits.split_at(self.start).1
    }
}

#[doc(hidden)]
#[derive(Debug)]
pub enum LengthError {
    Missing { index: usize, width: usize },
    Overflow { current: usize, additional: usize },
    Size(usize),
}

#[doc(hidden)]
pub struct Parts<'a>(pub &'a [&'a str]);

impl Parts<'_> {
    pub const fn is_equal(left: &[u8], right: &[u8]) -> bool {
        if left.len() != right.len() {
            return false;
        }
        let mut i = 0;
        while i < left.len() && left[i] == right[i] {
            i += 1;
        }
        i == left.len()
    }

    pub const fn try_join<const N: usize>(mut self) -> Result<[u8; N], LengthError> {
        let mut bytes = [0; N];
        let mut tail = bytes.as_mut_slice();
        let mut len = 0usize;
        while let Some((&part, rest)) = self.0.split_first() {
            let Some(next) = len.checked_add(part.len()) else {
                return Err(LengthError::Overflow {
                    current: len,
                    additional: part.len(),
                });
            };
            len = next;
            if len <= N {
                let (head, next) = tail.split_at_mut(part.len());
                head.copy_from_slice(part.as_bytes());
                tail = next;
            }
            self.0 = rest;
        }
        if len == N {
            Ok(bytes)
        } else {
            Err(LengthError::Size(len))
        }
    }
}

/// A SQL `WHERE` clause checks its row bindings and a boolean condition.
#[derive(Debug)]
pub struct Filter<R> {
    pub rows: R,
    pub condition: bool,
}

/// Row types on the two sides of a SQL join.
#[derive(Debug)]
pub enum Join<L, R> {
    Inner(L, R),
    Left(L, Option<R>),
    Right(Option<L>, R),
    Full(Option<L>, Option<R>),
    Lateral(L, R),
    LeftLateral(L, Option<R>),
}

#[derive(Debug)]
pub struct Rows<R>(PhantomData<fn() -> R>);

/// A typed statement lending its current row until the next advance.
#[must_use = "drive the cursor to observe statement completion"]
pub trait Cursor<'row, 'd>: Sized {
    type Row;
    type Error;
    fn next(&'row mut self) -> impl Fiber<'d, Output = Result<Option<Self::Row>, Self::Error>>;
    /// Completes the statement and reports late errors. A read-only cursor may skip unread rows.
    fn finish(self) -> impl Fiber<'d, Output = Result<(), Self::Error>>;
}

#[derive(Debug)]
pub enum FinishError<E, F> {
    Operation(E),
    Commit(F),
    Rollback { operation: E, rollback: F },
}

impl<E, F> FinishError<E, F> {
    pub fn settle<T>(outcome: Result<T, E>, finish: Result<(), F>) -> Result<T, Self> {
        match (outcome, finish) {
            (Ok(value), Ok(())) => Ok(value),
            (Ok(_), Err(error)) => Err(Self::Commit(error)),
            (Err(error), Ok(())) => Err(Self::Operation(error)),
            (Err(cause), Err(rollback)) => Err(Self::Rollback {
                operation: cause,
                rollback,
            }),
        }
    }
}

#[doc(hidden)]
pub trait Output<M> {
    type Row;
}

/// At most one row.
#[derive(Debug)]
pub struct First;
impl<R> Output<First> for Option<R> {
    type Row = R;
}
/// All rows collected into an owned `Vec<R>`.
#[derive(Debug)]
pub struct Many;
impl<R> Output<Many> for Vec<R> {
    type Row = R;
}
/// Rows declared with `Rows<R>` for collection or streaming.
#[derive(Debug)]
pub struct Stream;
impl<R> Output<Stream> for Rows<R> {
    type Row = R;
}
/// An optional row with a nullable scalar.
#[derive(Debug)]
pub struct Scalar;
impl<R> Output<Scalar> for Option<Option<R>> {
    type Row = R;
}
#[derive(Debug)]
pub struct Command;
impl Output<Command> for () {
    type Row = ();
}
