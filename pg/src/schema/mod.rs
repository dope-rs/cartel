use crate::protocol::value::decode::plans;
use crate::protocol::{
    Reason,
    encode::Error,
    value::{
        decode, encode,
        encode::{Param, Parameters, sealed::Sealed as _},
    },
};
use crate::{
    Fiber,
    api::{
        Client, Input,
        results::{self, owned::Project},
        task::{
            self,
            sealed::{repeat, typed},
        },
        traits,
    },
    expr::input,
    port::{self, Instance, ready::targets::Route},
    reply,
};
use desc::Validate as _;
use std::mem;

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
type FrameLengths = (i32, i32);

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct QueryMeta<'a> {
    pub(crate) name: &'a str,
    pub(crate) sql: &'a str,
    pub(crate) param_oids: &'a [u32],
    pub(crate) result: result::Kind,
    pub(crate) dynamic_types: u8,
}

const _: () = assert!(mem::size_of::<QueryMeta<'_>>() == 7 * mem::size_of::<usize>());

impl<'a> QueryMeta<'a> {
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
        if crate::sql::Parts::is_equal(Q::STATEMENT_NAME.as_bytes(), LTREE_PROBE_NAME.as_bytes()) {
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
        let params = Q::PARAM_OIDS.len();
        if params > i16::MAX as usize {
            return Err(Error::ParameterCount {
                declared: params as i16,
                types: params,
            });
        }
        let actual = <Q::Params<'a> as Parameters<Q>>::Values::<'a>::COUNT;
        if actual != params {
            return Err(Error::ParameterValueCount {
                expected: params,
                actual,
            });
        }
        let mut index = 0;
        while index < params {
            if Q::PARAM_OIDS[index] == 0 {
                return Err(Error::ParameterOidZero { index });
            }
            index += 1;
        }
        if let Err(error) = Self::check_codes::<true>(Q::PARAM_FORMAT_CODES, params) {
            return Err(error);
        }
        if let Err(error) =
            Self::check_codes::<false>(Q::RESULT_FORMAT_CODES, Q::N_RESULT_COLS as usize)
        {
            return Err(error);
        }
        <Q::Row as Row>::Description::FORMATS.validate(Q::RESULT_FORMAT_CODES, Q::N_RESULT_COLS)
    }

    const fn check_codes<const PARAMETERS: bool>(
        formats: &[u16],
        expected: usize,
    ) -> Result<(), Error> {
        let actual = formats.len();
        if actual > 1 && actual != expected {
            return Err(if PARAMETERS {
                Error::ParameterFormatCount { actual, expected }
            } else {
                Error::ResultFormatCount { actual, expected }
            });
        }
        let mut index = 0;
        while index < formats.len() {
            let actual = formats[index];
            if actual > 1 {
                return Err(if PARAMETERS {
                    Error::ParameterFormat { index, actual }
                } else {
                    Error::ResultFormat { index, actual }
                });
            }
            index += 1;
        }
        Ok(())
    }
}

pub(crate) const fn format_at(codes: &[u16], index: usize) -> u16 {
    match codes {
        [] => 0,
        [code] => *code,
        _ => codes[index],
    }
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
    type Params<'p>: encode::Parameters<Self> + 'p;
    type Row: Row;
    type Result: result::Shape;

    const STATEMENT_NAME: &str;
    const SQL: &str;
    const PARAM_OIDS: &[u32] = &[];
    const BIND: Bind<'static, Self>;
    const N_RESULT_COLS: u16 = <Self::Row as Row>::Description::FORMATS.write(&mut [], 0) as u16;

    const PARAM_FORMAT_CODES: &[u16] = &[1];
    const RESULT_FORMAT_CODES: &[u16] = &[1];
    fn cursor<'app, 'port: 'app, 'd: 'port, G, Q, I, R, S, const ID: u8>(
        client: Client<'app, 'port, 'd, I, ID, R, S>,
        params: Self::Params<'_>,
    ) -> impl for<'r> crate::sql::Cursor<
        'r,
        'd,
        Error = reply::Error<'d, ID>,
        Row = <Self::Row as Row>::View<'r>,
    > + use<'app, 'port, 'd, Self, G, Q, I, R, S, ID>
    where
        Self: Sized + TypedQuery<Result = result::Rows>,
        I: Instance<Queries: Contains<(Self, G, Q)> + 'd>,
        R: Route<'d, ID>,
        S: Input<'d>,
    {
        let stream = task::Stream::<_, _, (QueryRow<'port, 'd, Self>, ()), ID, true, _>::typed::<
            Self,
            S,
        >(client, params);
        results::Cursor::new(stream)
    }

    fn stream<'app, 'port: 'app, 'd: 'port, GroupPath, ItemPath, I, R, S, P, const ID: u8, V>(
        client: Client<'app, 'port, 'd, I, ID, R, S>,
        params: Self::Params<'_>,
    ) -> impl traits::Stream<'d, ID, Item = V>
    + use<'app, 'port, 'd, Self, P, GroupPath, ItemPath, I, R, S, ID, V>
    where
        Self: Sized + TypedQuery<Result = result::Rows>,
        I: Instance<Queries: Contains<(Self, GroupPath, ItemPath)> + 'd>,
        R: Route<'d, ID>,
        S: Input<'d>,
        P: Project<
                Result<Option<QueryRow<'port, 'd, Self>>, reply::Error<'d, ID>>,
                Output = Result<Option<V>, reply::Error<'d, ID>>,
            >,
    {
        task::Stream::<_, _, (QueryRow<'port, 'd, Self>, P), ID, false, _>::typed::<Self, S>(
            client, params,
        )
    }

    fn run<'app, 'port, 'd, GroupPath, ItemPath, I, R, S, X, P, const ID: u8>(
        client: Client<'app, 'port, 'd, I, ID, R, S>,
        params: Self::Params<'_>,
    ) -> impl Fiber<'d, Output = P::Output>
    + use<'app, 'port, 'd, Self, GroupPath, ItemPath, X, I, R, S, P, ID>
    where
        Self: Sized,
        I: Instance<Queries: Contains<(Self, GroupPath, ItemPath)> + 'd>,
        R: Route<'d, ID>,
        S: Input<'d>,
        X: port::raw::Read<'port, 'd, Row = Self::Row, Shape = Self::Result>,
        P: Project<Result<X::Output, reply::Error<'d, ID>>>,
    {
        typed::<I, R, Self, S, X, ID, _>(client, params, P::default())
    }

    #[doc(hidden)]
    fn each<
        'app,
        'port: 'app,
        'd: 'port,
        GroupPath,
        ItemPath,
        I,
        R,
        X,
        P,
        const ID: u8,
        const N: usize,
    >(
        client: Client<'app, 'port, 'd, I, ID, R>,
        params: &[Self::Params<'_>; N],
    ) -> impl Fiber<'d, Output = P::Batch<N>>
    where
        Self: Sized,
        I: Instance<Queries: Contains<(Self, GroupPath, ItemPath)> + 'd>,
        R: Route<'d, ID>,
        X: port::raw::Read<'port, 'd, Row = Self::Row, Shape = Self::Result>,
        P: Project<Result<X::Output, reply::Error<'d, ID>>>,
    {
        repeat::<I, R, Self, X, _, ID, N>(client, params)
    }
}

type QueryRow<'p, 'd, Q, const S: bool = false> = results::Row<'p, 'd, <Q as TypedQuery>::Row, S>;

pub trait QueryGroup {
    #[doc(hidden)]
    type Items: groups::Items;
}

pub trait QuerySet: Sized {
    #[doc(hidden)]
    type Groups: groups::List;

    const PREPARE: Prepare<'static, Self>;
}

#[doc(hidden)]
pub trait Contains<P>: QuerySet<Groups: groups::List<P>> {}
impl<P, S: QuerySet<Groups: groups::List<P>>> Contains<P> for S {}

pub trait Row: Sized {
    type Description: desc::Validate;
    type Decoder: plans::Decoder<Self>;
    type View<'row>;

    fn decode<'row>(reader: &mut decode::RowReader<'row>)
    -> Result<Self::View<'row>, crate::Error>;

    fn decode_owned(reader: &mut decode::RowReader<'_>) -> Result<Self, crate::Error>;
}

impl Row for () {
    type Description = Self;
    type Decoder = ();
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
    type Decoder = plans::Leaf;
    type View<'row> = T::View<'row>;

    fn decode<'row>(reader: &mut decode::RowReader<'row>) -> Result<T::View<'row>, crate::Error> {
        reader.read::<T>().map_err(crate::Error::Protocol)
    }

    fn decode_owned(reader: &mut decode::RowReader<'_>) -> Result<Self, crate::Error> {
        T::into_owned(T::decode(reader)?)
    }
}

#[doc(hidden)]
pub trait Field: input::Input + Sized {
    type View<'row>;
    type Storage: retained::Store<Self>;
    const TARGET: desc::Target;
    const FORMAT: u16 = 1;
    const DYNAMIC_TYPES: u8 = 0;
    const FIXED_BYTES: usize = 0;

    fn read<'row>(column: decode::Column<'row>) -> Result<Self::View<'row>, Reason>;
    fn null<'row>(column: u16) -> Result<Self::View<'row>, Reason> {
        Err(Reason::ColumnNull { column })
    }
    fn check(_: Self::View<'_>) -> Result<(), crate::Error> {
        Ok(())
    }
    fn into_owned<'row>(value: Self::View<'row>) -> Result<Self, crate::Error>;
}

impl<T: Field<Null = ()>> Field for Option<T> {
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

pub(crate) trait Scalar: Copy + input::Input<Null = ()> {
    const WIDTH: usize;
    fn read(column: decode::Column<'_>) -> Result<Self, Reason>;
}

impl<T: Scalar + Param> Field for T {
    type View<'row> = Self;
    type Storage = retained::Owned;
    const TARGET: desc::Target = desc::Target::Exact(T::OID);
    const FIXED_BYTES: usize = T::WIDTH;

    fn read<'row>(column: decode::Column<'row>) -> Result<Self, Reason> {
        <T as Scalar>::read(column)
    }

    fn into_owned<'row>(value: Self) -> Result<Self, crate::Error> {
        Ok(value)
    }
}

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
