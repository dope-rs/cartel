use crate::wire;
use o3::proof::decimal;
use std::num;

/// a value read from a reply, by derive a list of its fields
///
/// ```
/// #[derive(redis::Shape)] // a list of its own, side by side with the next one, or a name and its value in a map
/// struct Pair(String, u64);
///
/// #[derive(redis::Shape)]
/// #[shape(flat)] // side by side alone: the list in front is its first field
/// struct Entry(Vec<String>, f64);
///
/// #[derive(redis::Shape)]
/// #[shape(map)] // by the names of a map
/// struct User { name: String, age: Option<u64> }
///
/// #[derive(redis::Shape)]
/// #[shape(lines)] // by the lines `name:value` of INFO
/// struct Clients { connected_clients: u64 }
///
/// #[derive(redis::Shape)]
/// enum Job {
///     #[shape(integer)]
///     Wait(i64),
///     #[shape(tag = "job")] // a list that begins with it
///     Take(Pair),
/// }
/// ```
pub trait Shape: Sized {
    /// how many replies one value takes where values lie side by side; 0: one, and never a list
    const WIDTH: usize = 1;
    /// a list in front of these is the first reply of the first one
    const FLAT: bool = false;

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error>;

    /// one of the values that lie side by side
    fn row(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        Self::read(reply)
    }
}

/// how the values of a list lie
pub(crate) enum Lay {
    /// each is a reply of its own
    Own,
    /// each takes its replies side by side with the next one
    Row,
    /// each is one reply, and the server has laid so many of them in a list
    Deep(usize),
}

impl Lay {
    /// what a list says of its values, and how many there are
    fn of<T: Shape>(reply: &mut wire::Reply<'_>) -> Result<(usize, Self), crate::Error> {
        let item = reply.next()?;
        let count = match item {
            wire::Item::List(0) => return Ok((0, Self::Own)),
            wire::Item::List(count) => match reply.peek()? {
                wire::Item::List(width) if T::WIDTH == 0 => {
                    use crate::wire::Broken;
                    let count = count.checked_mul(width).ok_or(Broken::ODD)?;
                    return Ok((count, Self::Deep(width)));
                }
                wire::Item::List(_) if !T::FLAT => return Ok((count, Self::Own)),
                _ => count,
            },
            wire::Item::Map(_) => item.count(0)?,
            other => return other.wrong("a list"),
        };
        let width = T::WIDTH.max(1);
        if !count.is_multiple_of(width) {
            return item.wrong("whole rows");
        }
        Ok((count / width, Self::Row))
    }

    fn value<T: Shape>(&self, reply: &mut wire::Reply<'_>, at: usize) -> Result<T, crate::Error> {
        match *self {
            Self::Own => T::read(reply),
            Self::Row => T::row(reply),
            Self::Deep(width) => {
                if at.is_multiple_of(width) {
                    reply.list(width)?;
                }
                T::read(reply)
            }
        }
    }

    pub(crate) fn values<T: Shape>(
        &self,
        reply: &mut wire::Reply<'_>,
        count: usize,
    ) -> Result<Vec<T>, crate::Error> {
        let mut values = Vec::with_capacity(count.min(1 + reply.left() / 3));
        match self {
            Self::Own => {
                for _ in 0..count {
                    values.push(T::read(reply)?);
                }
            }
            Self::Row => {
                for _ in 0..count {
                    values.push(T::row(reply)?);
                }
            }
            Self::Deep(_) => {
                for at in 0..count {
                    values.push(self.value(reply, at)?);
                }
            }
        }
        Ok(values)
    }

    fn array<T: Shape, const N: usize>(
        &self,
        reply: &mut wire::Reply<'_>,
    ) -> Result<[T; N], crate::Error> {
        use o3::store::vector::{Borne, Dropped};
        let mut items = Borne::<T, usize, N, Dropped>::blank();
        let mut at = 0;
        loop {
            while let Ok(place) = items.vacant() {
                place.insert(self.value(reply, at)?);
                at += 1;
            }
            items = match items.whole() {
                Ok(all) => return Ok(all),
                Err(items) => items,
            };
        }
    }
}

/// one reply that may be another than `T`: a list where `T` may be one
const fn single<T: Shape>() -> usize {
    if T::WIDTH == 0 { 0 } else { 1 }
}

impl Shape for () {
    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        match reply.next()? {
            item @ (wire::Item::Nil | wire::Item::Error(_)) => item.wrong("a value"),
            item => match reply.pass(item.count(0)?)? {
                Some(text) => Err(crate::Error::refused(text)),
                None => Ok(()),
            },
        }
    }
}

impl Shape for bool {
    const WIDTH: usize = 0;

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        match reply.next()? {
            wire::Item::Boolean(value) => Ok(value),
            wire::Item::Integer(1) | wire::Item::Text(b"OK") => Ok(true),
            wire::Item::Integer(0) => Ok(false),
            other => other.wrong("a boolean"),
        }
    }
}

enum Digits<'l> {
    Number(i64),
    Text(&'l [u8]),
}

impl<'l> Digits<'l> {
    fn read(reply: &mut wire::Reply<'l>, wanted: &'static str) -> Result<Self, crate::Error> {
        if let Some(text) = reply.blob() {
            return Ok(Self::Text(text));
        }
        match reply.next()? {
            wire::Item::Integer(n) => Ok(Self::Number(n)),
            wire::Item::Boolean(is) => Ok(Self::Number(is.into())),
            wire::Item::Text(text) | wire::Item::Big(text) | wire::Item::Double(_, text) => {
                Ok(Self::Text(text))
            }
            other => other.wrong(wanted),
        }
    }
}

impl Shape for i64 {
    const WIDTH: usize = 0;

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        let wanted = "an integer";
        match Digits::read(reply, wanted)? {
            Digits::Number(n) => Ok(n),
            Digits::Text(bytes) => {
                use o3::proof::decimal::Signs;
                decimal::Parsing::<i64, Signs, decimal::Liberal, decimal::Entire>::parse(bytes)
                    .map_err(|_number| crate::Error::Form {
                        wanted,
                        found: "text",
                    })
            }
        }
    }
}

impl Shape for u64 {
    const WIDTH: usize = 0;

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        let wanted = "an unsigned integer";
        match Digits::read(reply, wanted)? {
            Digits::Number(n) => n.try_into().map_err(|_sign| crate::Error::Form {
                wanted,
                found: "a negative integer",
            }),
            Digits::Text(bytes) => {
                use o3::proof::decimal::Added;
                decimal::Parsing::<u64, Added, decimal::Liberal, decimal::Entire>::parse(bytes)
                    .map_err(|_number| crate::Error::Form {
                        wanted,
                        found: "text",
                    })
            }
        }
    }
}

impl Shape for Option<num::NonZeroU64> {
    const WIDTH: usize = 0;

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        Ok(Option::<u64>::read(reply)?.and_then(num::NonZeroU64::new))
    }
}

impl Shape for f64 {
    const WIDTH: usize = 0;

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        use crate::wire::double;
        let wanted = "an exact double";
        match reply.next()? {
            wire::Item::Double(n, _) => Ok(n),
            wire::Item::Text(bytes) => double(bytes).ok_or(crate::Error::Form {
                wanted,
                found: "text",
            }),
            wire::Item::Integer(n)
                if n.unsigned_abs().leading_zeros() + n.trailing_zeros()
                    >= u64::BITS - f64::MANTISSA_DIGITS =>
            {
                Ok(n as f64)
            }
            other => other.wrong(wanted),
        }
    }
}

impl Shape for String {
    const WIDTH: usize = 0;

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        use o3::data::bytes::text::Str;
        match Str::new(reply.text()?) {
            Ok(text) => Ok(text.text().into()),
            Err(_) => Err(crate::Error::Form {
                wanted: "UTF-8",
                found: "binary data",
            }),
        }
    }
}

impl Shape for Vec<u8> {
    const WIDTH: usize = 0;

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        Ok(reply.text()?.to_vec())
    }
}

impl<T: Shape> Shape for Result<T, crate::Report> {
    const WIDTH: usize = single::<T>();

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        let wire::Item::Error(text) = reply.peek()? else {
            return T::read(reply).map(Ok);
        };
        reply.skip()?;
        Ok(Err(crate::Report::new(text)))
    }
}

impl<T: Shape> Shape for Option<T> {
    const WIDTH: usize = single::<T>();

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        if reply.nil()? {
            return Ok(None);
        }
        T::read(reply).map(Some)
    }
}

impl<A: Shape, B: Shape> Shape for (A, B) {
    const WIDTH: usize = 2;

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        reply.list(Self::WIDTH)?;
        Self::row(reply)
    }

    fn row(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        Ok((A::read(reply)?, B::read(reply)?))
    }
}

impl<A: Shape, B: Shape, C: Shape> Shape for (A, B, C) {
    const WIDTH: usize = 3;

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        reply.list(Self::WIDTH)?;
        Self::row(reply)
    }

    fn row(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        Ok((A::read(reply)?, B::read(reply)?, C::read(reply)?))
    }
}

impl<T: Shape, const N: usize> Shape for [T; N] {
    const WIDTH: usize = if N == 0 { 1 } else { N };

    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        match Lay::of::<T>(reply)? {
            (count, lay) if count == N => lay.array(reply),
            (count, _) => wire::Item::List(count).wrong("a list of the declared width"),
        }
    }

    fn row(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        Lay::Own.array(reply)
    }
}

impl<T: Shape> Shape for Vec<T> {
    fn read(reply: &mut wire::Reply<'_>) -> Result<Self, crate::Error> {
        let (count, lay) = Lay::of::<T>(reply)?;
        lay.values(reply, count)
    }
}
