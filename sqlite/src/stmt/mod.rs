use crate::{
    conn::sealed::program,
    row::{self, column},
    sql,
};

pub(crate) mod answer;
pub(crate) mod args;
pub(crate) mod catalog;
pub(crate) mod index;
pub(crate) mod owned;
pub(crate) mod statics;

type Row<Q> = <<Q as crate::Query>::Answer as crate::Answer>::Row;

/// a query as the start judges it: a write that fails leaves nothing, a transaction is no query
///
/// ```compile_fail,E0080
/// # #[derive(sqlite::Table)]
/// # struct Row { id: i64 }
/// #[sqlite::queries]
/// impl Row {
///     fn put(id: i64) -> u64 { "INSERT OR FAIL INTO rows VALUES($1)" }
/// }
/// ```
#[derive(Clone, Copy)]
pub struct Stmt {
    pub(crate) name: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) params: usize,
    pub(crate) columns: column::Column,
    pub(crate) model: Option<&'static row::Model>,
    pub(crate) reads: bool,
    pub(crate) is_star: bool,
    pub(crate) is_counted: bool,
}

impl Stmt {
    pub(crate) fn judge(&self, program: &program::Program, wrong: &mut Vec<crate::Refusal>) {
        let mut refuse = |why: String| {
            wrong.push(crate::Refusal {
                name: self.name,
                sql: self.sql,
                why: why.into(),
            });
        };
        let (params, columns) = (program.params(), program.columns());
        let read = self.columns.count();
        if params != self.params {
            let given = self.params;
            refuse(format!(
                "arguments: the function gives {given}, the text takes {params}"
            ));
        }
        if columns != read {
            refuse(format!(
                "columns: the answer reads {read}, the text gives {columns}"
            ));
        }
        if program.is_read() != self.reads {
            let does = if self.reads { "writes" } else { "only reads" };
            refuse(format!("SQLite says that it {does}, its text does not"));
        }
    }

    pub const fn of<Q: for<'a> crate::Query<Params<'a>: crate::Args, Answer: crate::Answer>>()
    -> Self {
        const {
            use crate::{Args, row::shape::Shape};
            let columns = Row::<Q>::COLUMNS;
            sql::Told::check(Self::refusal(Q::SQL, columns.count() != 0));
            Self {
                name: Q::NAME,
                sql: Q::SQL,
                params: Q::Params::COUNT,
                columns,
                model: Row::<Q>::MODEL,
                reads: !Self::is_write::<Q>(),
                is_star: sql::Words::<true>(Q::SQL)
                    .has_pair("SELECT DISTINCT ALL RETURNING , .", "*"),
                is_counted: sql::Words::<true>(Q::SQL).verb().is_counted(),
            }
        }
    }

    pub(crate) const fn is_write<Q: crate::Query>() -> bool {
        const { sql::Words::<true>(Q::SQL).verb().is_write() }
    }

    const fn is_same(&self, other: &Self) -> bool {
        use o3::data::bytes::scan::Equal;
        Equal::matches(self.sql.as_bytes(), other.sql.as_bytes())
            && self.params == other.params
            && column::is_same(&self.columns, &other.columns)
    }

    pub(crate) fn is_like(&self, other: &Self) -> bool {
        self.model == other.model && column::is_same(&self.columns, &other.columns)
    }

    const fn is_torn(text: &str) -> bool {
        const ENDS: &str = "FAIL ROLLBACK";
        let words = sql::Words::<true>(text);
        words.has_pair("CONFLICT", ENDS)
            || words.has_pair("INSERT UPDATE", "OR") && words.has_pair("OR", ENDS)
            || words.has_call("RAISE") && words.has_pair("(", ENDS)
    }

    #[doc(hidden)]
    pub const fn refusal(text: &str, gives: bool) -> Option<sql::Told> {
        use o3::data::bytes::text::Clean;
        let verb = sql::Words::<true>(text).verb();
        let why = if Clean::read(text.as_bytes()).is_err() {
            "a statement holds no NUL"
        } else if verb.is_empty() {
            "a statement has at least one word"
        } else if let Some(why) = verb.refusal() {
            why
        } else if verb.is_among("PRAGMA") {
            "a PRAGMA is no query: `sqlite::Config` states the journal, `synchronous`, the cache and the wait for a lock, `#[sqlite::queries(user_version = ..)]` the version, and foreign keys are on"
        } else if verb.is_among("ATTACH DETACH") {
            "a database is one file: a service takes a second `sqlite::Database` with a `sqlite::Config` of its own"
        } else if verb.is_among("VACUUM") {
            "VACUUM writes the whole file anew and holds everybody meanwhile: `sqlite3 file VACUUM` while nobody is served"
        } else if verb.is_pair("CREATE", "TEMP TEMPORARY") {
            use crate::sql::TEMP;
            TEMP
        } else if Self::is_torn(text) {
            "a write that fails leaves nothing, and only `tx` ends its transaction: without FAIL and ROLLBACK SQLite undoes the statement, `OR IGNORE` and `ON CONFLICT .. DO` go on"
        } else if !gives && verb.is_query() {
            use crate::sql::GIVES;
            GIVES
        } else {
            return None;
        };
        Some(sql::Told::of(&[why]))
    }
}
