use crate::protocol::{encode::Error, value::encode};
use desc::Validate as _;
use std::mem;

pub mod array;
#[doc(hidden)]
pub mod desc;
mod row;

pub mod result;

#[doc(hidden)]
pub mod groups;
mod prepare;

pub(crate) use prepare::catalog::Cursor;
pub(crate) use row::sealed;
pub use row::{Field, Row};
pub(crate) type Description<P> = <P as Row>::Description;
#[doc(hidden)]
pub use {
    crate::protocol::encode::bind::{Bind, Span, Wire},
    prepare::Prepare,
};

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
        if cartel_core::sql::eq(Q::STATEMENT_NAME, LTREE_PROBE_NAME) {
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
        if <Q::Wire as Wire>::BUFFERED != (Q::N_PARAMS != 0) {
            return Err(Error::ParameterStorage {
                parameters: Q::N_PARAMS,
                buffered: <Q::Wire as Wire>::BUFFERED,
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
            Description::<Q::Row>::FORMATS.validate(Q::RESULT_FORMAT_CODES, Q::N_RESULT_COLS)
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
    type Params<'p>;
    type Row: Row;
    type Result: result::Shape;
    type Wire: Wire;

    const STATEMENT_NAME: &str;
    const SQL: &str;
    const PARAM_OIDS: &[u32];
    const N_PARAMS: i16 = Self::PARAM_OIDS.len() as i16;
    const BIND: Bind<Self>;
    const N_RESULT_COLS: u16 = Description::<Self::Row>::FORMATS.write(&mut [], 0) as u16;

    const PARAM_FORMAT_CODES: &[u16] = &[1];
    const RESULT_FORMAT_CODES: &[u16] = &[1];

    fn bind(params: &Self::Params<'_>) -> impl encode::Arguments;
}

pub trait QueryGroup {
    #[doc(hidden)]
    type Items: groups::Items;
}

pub trait QuerySet: Sized {
    #[doc(hidden)]
    type Groups: groups::List;

    const PREPARE: Prepare<Self>;
}
