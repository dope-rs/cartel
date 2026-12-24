mod homes;
mod names;
mod needs;
mod unique;

pub(crate) use homes::{Home, Homes};
pub(super) use names::Names;
pub(crate) use needs::Needs;
pub(crate) use unique::{Asked, Unique};

/// a write whose answer is read before it is kept: the server stops at Flush, then Sync keeps it or ROLLBACK undoes it
#[derive(Clone, Copy)]
pub(crate) enum Look {
    /// a read, or a write that its answer cannot refuse
    No,
    /// a read, unless one of these functions is the author's and writes
    Read(&'static [&'static str]),
    /// not when the login proves these terms
    Ask(Terms),
    /// always, and why
    Yes(&'static str),
}

#[derive(Clone, Copy)]
pub(crate) struct Terms {
    /// the plain table that it writes, none when only its functions matter
    pub(crate) table: Option<&'static str>,
    /// the columns that it compares with `=`, and the parameter of each
    pub(crate) keys: &'static [(&'static str, u16)],
    pub(crate) calls: &'static [&'static str],
    /// a second row is a fault
    pub(crate) is_one: bool,
    /// no row is a fault
    pub(crate) is_least: bool,
}

impl Look {
    pub(crate) const fn calls(&self) -> &'static [&'static str] {
        match self {
            Self::Read(calls) | Self::Ask(Terms { calls, .. }) => calls,
            Self::No | Self::Yes(_) => &[],
        }
    }

    pub(super) const fn of<
        Q: for<'a> cartel_core::Query<Params<'a>: crate::Args, Answer: crate::Answer>,
    >() -> Self {
        use crate::{
            Answer, Stmt,
            row::Leaf,
            sql::{Reach, Words},
            stmt::text::{ACTS, Text},
        };
        let calls = const { &Names::of(Q::SQL) };
        let calls = calls.all();
        if !Stmt::is_write::<Q>() {
            return match (Q::CALLS, calls) {
                (None, Some(calls)) if !calls.is_empty() => Self::Read(calls),
                _ => Self::No,
            };
        }
        if Text(Q::SQL).is_local() {
            return Self::No;
        }
        let words = Words::<false>(Q::SQL);
        let plain = const {
            use crate::{sql::Plain, stmt::text::SETS};
            &Plain::read(Q::SQL, SETS)
        };
        let reach = match plain {
            Some(plain) => plain.reach,
            None => Reach::Any,
        };
        let is_least = Q::Answer::LEAST && !matches!(reach, Reach::One);
        let is_one = Q::Answer::ONE && !matches!(reach, Reach::Any);
        if is_least && words.is_nested() {
            return Self::Yes("what its WITH has written stays when it meets no row");
        }
        if is_least && words.has_call(ACTS) {
            return Self::Yes("what its function has done stays when it meets no row");
        }
        let has_rows = Q::Answer::COLUMNS.count() != 0;
        if has_rows && !Leaf::is_sure(&Q::Answer::COLUMNS) {
            return Self::Yes("a type that it answers can refuse a value");
        }
        let calls: &[&str] = match calls {
            _ if !is_least && !is_one => &[],
            Some(calls) => calls,
            None => return Self::Yes("it calls more functions than a login asks for"),
        };
        let (table, keys): (_, &[_]) = match plain {
            _ if !has_rows && calls.is_empty() => return Self::No,
            _ if !has_rows => (None, &[]),
            None => return Self::Yes("it is no plain INSERT, UPDATE or DELETE of one table"),
            Some(plain) if !Q::Answer::ONE || is_one => (Some(plain.table), &[]),
            Some(plain) if !plain.names().is_empty() => (Some(plain.table), plain.names()),
            Some(_) if words.verb().is_among("INSERT") => {
                return Self::Yes("it may insert more than one row");
            }
            Some(_) => return Self::Yes("it compares no column with = that could be a key"),
        };
        Self::Ask(Terms {
            table,
            keys,
            calls,
            is_one,
            is_least,
        })
    }
}
