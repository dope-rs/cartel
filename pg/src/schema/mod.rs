use crate::protocol::{
    Reason,
    encode::{Error, Scope, put},
    value::{decode, encode, encode::Param},
};
use crate::{
    Fiber,
    api::{
        Client, Input, Wire, results,
        task::{self, sealed::repeat},
        traits,
    },
    port::{self, Instance, ready::targets::Route},
    reply,
};
use desc::Validate as _;
use std::{array::IntoIter, mem};

pub mod array;
mod bind;
#[doc(hidden)]
pub mod desc;
pub(crate) mod sealed;

pub mod result;
#[doc(hidden)]
pub mod retained;

#[doc(hidden)]
pub mod groups;
mod prepare;

pub use bind::Bind;
pub(crate) use prepare::Cursor;
pub use prepare::Prepare;

const LTREE_PROBE_NAME: &str = "__cartel_type_ltree";

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct QueryMeta<'a> {
    pub(crate) name: &'a str,
    pub(crate) sql: &'a str,
    pub(crate) param_oids: &'a [u32],
    pub(crate) result: result::Kind,
    pub(crate) dynamic_types: u8,
}

const _: () = assert!(mem::size_of::<QueryMeta<'_>>() == 7 * mem::size_of::<usize>());

impl QueryMeta<'_> {
    #[doc(hidden)]
    pub const fn try_sql<const N: usize>(mut parts: &[&str]) -> Result<[u8; N], Error> {
        let mut bytes = [0; N];
        let mut tail = bytes.as_mut_slice();
        let mut len = 0;
        while let Some((&part, rest)) = parts.split_first() {
            len = match groups::add(Scope::Preparation, len, part.len()) {
                Ok(next) => next,
                Err(error) => return Err(error),
            };
            if len <= N {
                tail = put(tail, part.as_bytes());
            }
            parts = rest;
        }
        if len != N {
            return Err(Error::PreparationSize {
                expected: len,
                actual: N,
            });
        }
        Ok(bytes)
    }

    pub(crate) const fn check<Q: TypedQuery>() -> Result<(), Error> {
        let result = <Q::Result as result::Shape>::KIND;
        if matches!(result, result::Kind::Rows) != (Q::N_RESULT_COLS != 0)
            || (<Q::Result as result::Shape>::SCALAR && Q::N_RESULT_COLS != 1)
        {
            return Err(Error::ResultShape {
                kind: result,
                columns: Q::N_RESULT_COLS,
            });
        }
        if Q::STATEMENT_NAME.is_empty() {
            return Err(Error::StatementNameEmpty);
        }
        if is_same_name(Q::STATEMENT_NAME, LTREE_PROBE_NAME) {
            return Err(Error::StatementNameReserved);
        }
        if let Some(position) = nul(Q::STATEMENT_NAME) {
            return Err(Error::StatementNameNul { position });
        }
        if let Some(position) = nul(Q::SQL) {
            return Err(Error::StatementSqlNul { position });
        }
        if Q::N_RESULT_COLS > i16::MAX as u16 {
            return Err(Error::ResultCount {
                declared: Q::N_RESULT_COLS,
            });
        }
        if Q::N_PARAMS < 0 || Q::N_PARAMS as usize != Q::PARAM_OIDS.len() {
            return Err(Error::ParameterCount {
                declared: Q::N_PARAMS,
                types: Q::PARAM_OIDS.len(),
            });
        }
        if <Q::Wire<'_> as Wire<'_>>::BUFFERED != (Q::N_PARAMS != 0) {
            return Err(Error::ParameterStorage {
                parameters: Q::N_PARAMS,
                buffered: <Q::Wire<'_> as Wire<'_>>::BUFFERED,
            });
        }
        let params = Q::N_PARAMS as usize;
        if let Err(error) = Self::check_codes(Q::PARAM_FORMAT_CODES, params, FormatKind::Parameter)
        {
            return Err(error);
        }
        if let Err(error) = Self::check_codes(
            Q::RESULT_FORMAT_CODES,
            Q::N_RESULT_COLS as usize,
            FormatKind::Result,
        ) {
            return Err(error);
        }
        if let Err(error) =
            <Q::Row as Row>::Description::FORMATS.validate(Q::RESULT_FORMAT_CODES, Q::N_RESULT_COLS)
        {
            return Err(error);
        }
        Ok(())
    }

    const fn check_codes(formats: &[u16], expected: usize, kind: FormatKind) -> Result<(), Error> {
        if formats.len() > 1 && formats.len() != expected {
            return Err(match kind {
                FormatKind::Parameter => Error::ParameterFormatCount {
                    actual: formats.len(),
                    expected,
                },
                FormatKind::Result => Error::ResultFormatCount {
                    actual: formats.len(),
                    expected,
                },
            });
        }
        let mut index = 0;
        while index < formats.len() {
            let actual = formats[index];
            if actual > 1 {
                return Err(match kind {
                    FormatKind::Parameter => Error::ParameterFormat { index, actual },
                    FormatKind::Result => Error::ResultFormat { index, actual },
                });
            }
            index += 1;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum FormatKind {
    Parameter,
    Result,
}

pub(crate) const fn format_at(codes: &[u16], index: usize) -> u16 {
    match codes {
        [] => 0,
        [code] => *code,
        _ => codes[index],
    }
}

const fn is_same_name(left: &str, right: &str) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left.as_bytes()[index] != right.as_bytes()[index] {
            return false;
        }
        index += 1;
    }
    true
}

const fn nul(value: &str) -> Option<usize> {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == 0 {
            return Some(index);
        }
        index += 1;
    }
    None
}

pub trait TypedQuery {
    type Params<'p>: encode::Parameters<Self>;
    type Row: Row;
    type Result: result::Shape;
    type Wire<'d>: Wire<'d>;

    const STATEMENT_NAME: &str;
    const SQL: &str;
    const PARAM_OIDS: &[u32];
    const N_PARAMS: i16 = Self::PARAM_OIDS.len() as i16;
    const BIND: Bind<'static, Self>;
    const N_RESULT_COLS: u16 = <Self::Row as Row>::Description::FORMATS.write(&mut [], 0) as u16;

    const PARAM_FORMAT_CODES: &[u16] = &[1];
    const RESULT_FORMAT_CODES: &[u16] = &[1];

    fn stream<'app, 'port: 'app, 'd: 'port, GroupPath, ItemPath, I, R, S, const ID: u8>(
        client: Client<'app, 'port, 'd, I, ID, R, S>,
        params: Self::Params<'_>,
    ) -> impl traits::Stream<'d, ID, Item = results::Row<'port, 'd, Self::Row>>
    + use<'app, 'port, 'd, Self, GroupPath, ItemPath, I, R, S, ID>
    where
        Self: Sized + TypedQuery<Result = result::Rows>,
        I: Instance<Queries: 'd>,
        R: Route<'d, ID>,
        S: Input<'d>,
        <I::Queries as QuerySet>::Groups: groups::List<(Self, GroupPath, ItemPath)>,
    {
        task::Stream::<_, _, results::Row<'port, 'd, Self::Row>, ID, false, true, _>::typed::<Self, S>(
            client, params,
        )
    }

    #[doc(hidden)]
    fn each<
        'a,
        'p,
        'app,
        'port: 'app,
        'd: 'port,
        GroupPath,
        ItemPath,
        X,
        I,
        R,
        O,
        const ID: u8,
        const N: usize,
    >(
        client: Client<'app, 'port, 'd, I, ID, R>,
        params: &'a [Self::Params<'p>; N],
    ) -> impl Fiber<'d, Output = O>
    where
        Self: Sized,
        I: Instance<Queries: 'd>,
        R: Route<'d, ID>,
        X: port::raw::Read<'port, 'd, Row = Self::Row, Shape = Self::Result>,
        O: From<IntoIter<Result<X::Output, reply::Error<'d, ID>>, N>>,
        <I::Queries as QuerySet>::Groups: groups::List<(Self, GroupPath, ItemPath)>,
    {
        repeat::<I, R, Self, X, O, ID, N>(client, params)
    }
}

pub trait QueryGroup {
    #[doc(hidden)]
    type Items: groups::Items;
}

pub trait QuerySet: Sized {
    #[doc(hidden)]
    type Groups: groups::List;

    const PREPARE: Prepare<'static, Self>;
}

pub trait Row: Sized {
    type Description: desc::Validate;
    type View<'row>;

    fn decode<'row>(reader: &mut decode::RowReader<'row>)
    -> Result<Self::View<'row>, crate::Error>;

    fn decode_owned(reader: &mut decode::RowReader<'_>) -> Result<Self, crate::Error>;
}

impl Row for () {
    type Description = Self;
    type View<'row> = ();

    fn decode<'row>(_: &mut decode::RowReader<'row>) -> Result<Self::View<'row>, crate::Error> {
        Ok(())
    }

    fn decode_owned(_: &mut decode::RowReader<'_>) -> Result<Self, crate::Error> {
        Ok(())
    }
}

cartel_gen::pg_rows!(A, B, C, D);

impl<T: Field> Row for T {
    type Description = Self;
    type View<'row> = T::View<'row>;

    fn decode<'row>(reader: &mut decode::RowReader<'row>) -> Result<T::View<'row>, crate::Error> {
        reader.read::<T>().map_err(crate::Error::Protocol)
    }

    fn decode_owned(reader: &mut decode::RowReader<'_>) -> Result<Self, crate::Error> {
        T::into_owned(T::decode(reader)?)
    }
}

#[doc(hidden)]
pub trait Field: sealed::Sealed + Sized {
    type View<'row>;
    type Storage: retained::Store<Self>;
    const TARGET: desc::Target;
    const FORMAT: u16 = 1;
    const DYNAMIC_TYPES: u8 = 0;

    fn read<'row>(column: decode::Column<'row>) -> Result<Self::View<'row>, Reason>;
    fn null<'row>(column: u16) -> Result<Self::View<'row>, Reason> {
        Err(Reason::ColumnNull { column })
    }
    fn check(_: Self::View<'_>) -> Result<(), crate::Error> {
        Ok(())
    }
    fn into_owned<'row>(value: Self::View<'row>) -> Result<Self, crate::Error>;
}

impl<T: Field + Nullable> Field for Option<T> {
    type View<'row> = Option<T::View<'row>>;
    type Storage = retained::Optional;
    const TARGET: desc::Target = T::TARGET;
    const FORMAT: u16 = T::FORMAT;
    const DYNAMIC_TYPES: u8 = T::DYNAMIC_TYPES;

    fn read<'row>(column: decode::Column<'row>) -> Result<Self::View<'row>, Reason> {
        T::read(column).map(Some)
    }

    fn null<'row>(_: u16) -> Result<Self::View<'row>, Reason> {
        Ok(None)
    }

    fn check(value: Self::View<'_>) -> Result<(), crate::Error> {
        value.map_or(Ok(()), T::check)
    }

    fn into_owned<'row>(value: Self::View<'row>) -> Result<Self, crate::Error> {
        value.map(T::into_owned).transpose()
    }
}

pub(crate) trait Nullable {}

impl<T: Scalar> Nullable for T {}
impl Nullable for String {}
impl Nullable for crate::Text {}
impl Nullable for crate::Jsonb {}
impl Nullable for crate::Ltree {}
impl Nullable for Vec<u8> {}
impl<T: crate::expr::Item> Nullable for Vec<T> {}

pub(crate) trait Scalar: Copy {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason>;
}

impl<T: Scalar + Param> Field for T {
    type View<'row> = Self;
    type Storage = retained::Owned;
    const TARGET: desc::Target = desc::Target::Exact(T::OID);

    fn read<'row>(column: decode::Column<'row>) -> Result<Self, Reason> {
        <T as Scalar>::read(column)
    }

    fn into_owned<'row>(value: Self) -> Result<Self, crate::Error> {
        Ok(value)
    }
}

impl Scalar for bool {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        column.read_bool()
    }
}

cartel_gen::pg_scalars!(Scalar);

impl Field for String {
    type View<'row> = &'row str;
    type Storage = retained::Owned;
    const TARGET: desc::Target = desc::Target::String;

    fn read<'row>(column: decode::Column<'row>) -> Result<&'row str, Reason> {
        Ok(column.text()?.as_str())
    }

    fn into_owned(value: &str) -> Result<Self, crate::Error> {
        crate::Error::try_string(value)
    }
}

impl Field for Vec<u8> {
    type View<'row> = &'row [u8];
    type Storage = retained::Owned;
    const TARGET: desc::Target = desc::Target::Exact(desc::BYTEA);

    fn read<'row>(column: decode::Column<'row>) -> Result<&'row [u8], Reason> {
        Ok(column.bytes())
    }

    fn into_owned(value: &[u8]) -> Result<Self, crate::Error> {
        crate::Error::try_copy(value)
    }
}

impl Scalar for crate::Uuid {
    fn read(column: decode::Column<'_>) -> Result<Self, Reason> {
        Ok(Self::from_bytes(*column.fixed()?))
    }
}

impl<T: array::Kind> Field for Vec<T> {
    type View<'row> = array::Array<'row, T::View<'row>>;
    type Storage = retained::Owned;
    const TARGET: desc::Target = T::ARRAY;

    fn read<'row>(column: decode::Column<'row>) -> Result<Self::View<'row>, Reason> {
        column.array::<T>()
    }

    fn check(value: Self::View<'_>) -> Result<(), crate::Error> {
        for element in value {
            element?;
        }
        Ok(())
    }

    fn into_owned<'row>(value: Self::View<'row>) -> Result<Self, crate::Error> {
        value.try_collect()
    }
}
