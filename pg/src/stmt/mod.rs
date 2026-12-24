use crate::{row, sql, value, wire};
use o3::data::bytes::{
    scan,
    write::{self, Scribe as _},
};

pub(crate) mod answer;
pub(crate) mod args;
pub(crate) mod bound;
pub(crate) mod catalog;
pub(crate) mod frame;
pub(crate) mod look;
pub(crate) mod plan;
mod seal;
pub(crate) mod text;
mod types;

pub(crate) use seal::Seal;
pub(crate) use types::Types;

/// a prepared statement of a catalog: its name, its text, what it takes and gives
///
/// ```compile_fail,E0080
/// # #[derive(pg::Table)]
/// # struct Row { id: i64 }
/// #[pg::queries]
/// impl Row {
///     fn start() { "BEGIN" }
/// }
/// ```
/// what stays in a connection, or ends a transaction of another, is no query
#[derive(Clone, Copy)]
pub struct Stmt {
    pub(crate) name: &'static str,
    pub(crate) look: look::Look,
    pub(crate) types: Types,
    pub(crate) sql: &'static str,
    columns: sql::Column<row::Leaf>,
}

impl Stmt {
    #[doc(hidden)]
    pub fn read<Q: for<'a> cartel_core::Query<Params<'a>: crate::Args, Answer: crate::Answer>>(
        count: u64,
        rows: &[u8],
    ) -> Result<(), crate::Error> {
        use crate::Answer;
        if matches!(
            const { look::Look::of::<Q>() },
            look::Look::No | look::Look::Read(_)
        ) {
            return Ok(());
        }
        Q::Answer::own(Q::Answer::view(count, rows)?).map(drop)
    }

    pub(crate) fn close(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        Ok(out.put(wire::named(b"C", self.name))?)
    }

    pub(crate) fn refused(&self, report: crate::Report) -> crate::Error {
        crate::Error::Statement {
            name: self.name,
            sql: self.sql,
            report,
        }
    }

    pub const fn of<
        Q: for<'a> cartel_core::Query<Params<'a>: crate::Args, Answer: crate::Answer>,
    >() -> Self {
        const {
            use crate::{Answer, Args as _, defaults::QUESTION};
            use o3::data::bytes::text::Clean;
            let (name, query) = (Q::NAME, Q::SQL);
            let types = Q::Params::TYPES;
            assert!(
                Q::Answer::COLUMNS.count() <= 1664,
                "PostgreSQL answers with at most 1664 columns"
            );
            assert!(
                !name.is_empty() && name.len() <= 63,
                "the name of a statement has 1 to 63 bytes"
            );
            assert!(
                Clean::read(name.as_bytes()).is_ok(),
                "the name of a statement holds a NUL"
            );
            assert!(
                !query.is_empty() && Clean::read(query.as_bytes()).is_ok(),
                "the text of a statement is empty or holds a NUL"
            );
            sql::Told::check(Self::refusal(query, Q::CALLS, true));
            assert!(
                types.count() <= i16::MAX as usize,
                "a statement has at most 32767 arguments"
            );
            assert!(
                64 + 2 * name.len() + query.len() + 4 * types.count() <= QUESTION,
                "the text of a statement is longer than `QUESTION`"
            );
            Self {
                name,
                look: look::Look::of::<Q>(),
                sql: query,
                types,
                columns: Q::Answer::COLUMNS,
            }
        }
    }

    #[doc(hidden)]
    pub const fn refusal(sql: &str, calls: Option<crate::Calls>, gives: bool) -> Option<sql::Told> {
        text::Text(sql).refusal(calls, gives)
    }

    pub(crate) const fn is_write<Q: cartel_core::Query>() -> bool {
        const { text::Text(Q::SQL).is_write() || matches!(Q::CALLS, Some(crate::Calls::Write)) }
    }

    pub(crate) const fn index<S, Q>() -> u16
    where
        S: crate::Catalog + crate::Holds<Q::Model>,
        Q: for<'a> cartel_core::Query<Params<'a>: crate::Args, Answer: crate::Answer>,
    {
        const {
            use cartel_core::Place;
            let Place { at, item } = Place::of::<S, Q>(S::LISTS);
            assert!(
                item.is_same(&Self::of::<Q>()),
                "the catalog holds another statement in the place that this one names"
            );
            at
        }
    }

    const fn is_same(&self, other: &Self) -> bool {
        use o3::data::bytes::scan::Equal;
        Equal::matches(self.name.as_bytes(), other.name.as_bytes())
            && Equal::matches(self.sql.as_bytes(), other.sql.as_bytes())
            && self.types.is_same(other.types)
            && row::Leaf::is_same(&self.columns, &other.columns)
    }

    const fn model(&self) -> &str {
        match scan::Hit::find(self.name.as_bytes(), b".") {
            Ok(hit) => self.name.split_at(hit.parts().0.len()).0,
            Err(_) => self.name,
        }
    }

    pub(crate) fn parse(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        let args = self.types.count();
        let size = 8 + self.name.len() + self.sql.len() + 4 * args;
        let size = (size as i32).to_be_bytes();
        let text = (self.name, (b"\0", (self.sql, b"\0")));
        out.put((b"P", (size, (text, (args as i16).to_be_bytes()))))?;
        let mut types = self.types;
        while let Types::Next(oid, tail) = types {
            out.put(oid.to_be_bytes())?;
            types = *tail;
        }
        Ok(out.put(wire::named(b"D", self.name))?)
    }

    pub(crate) fn takes(&self, found: u16) -> Result<(), crate::Error> {
        let wanted = self.types.count();
        if usize::from(found) != wanted {
            return Err(crate::Error::Params {
                name: self.name,
                wanted,
                found,
            });
        }
        Ok(())
    }

    pub(crate) fn needs(&self, bytes: &[u8]) -> Result<look::Needs, crate::Error> {
        let (head, mut rest) = bytes
            .split_first_chunk()
            .ok_or(crate::Error::Broken("missing column count"))?;
        let found = u16::from_be_bytes(*head);
        let (columns, wanted) = match (self.columns.count(), found) {
            (0, 1) => (&row::Leaf::VOID, 1),
            (wanted, _) => (&self.columns, wanted),
        };
        if usize::from(found) != wanted {
            return Err(crate::Error::Columns {
                name: self.name,
                wanted,
                found,
            });
        }
        let mut column = 0;
        let mut needs = look::Needs::default();
        self.fields(columns, &mut rest, &mut column, &mut needs)?;
        match rest {
            [] => Ok(needs),
            _ => Err(crate::Error::Broken("trailing RowDescription data")),
        }
    }

    fn fields(
        &self,
        field: &sql::Column<row::Leaf>,
        rest: &mut &[u8],
        column: &mut usize,
        needs: &mut look::Needs,
    ) -> Result<(), crate::Error> {
        let (leaf, null) = match field {
            sql::Column::Group { items, .. } => {
                for item in *items {
                    self.fields(item, rest, column, needs)?;
                }
                return Ok(());
            }
            sql::Column::Value { leaf, null } => (leaf, null),
        };
        *column += 1;
        let tail = scan::Hit::find(rest, &[0])
            .map_err(|_dry| crate::Error::Broken("unterminated column name"))?
            .split()
            .1;
        let (meta, tail) = tail
            .split_first_chunk::<18>()
            .ok_or(crate::Error::Broken("short column metadata"))?;
        let [e, f, g, h, i, j, a, b, c, d, ..] = *meta;
        let found = u32::from_be_bytes([a, b, c, d]);
        if !null && matches!(self.look, look::Look::Ask(_)) {
            needs.columns.push(*column as i16);
            needs.tables.push(u32::from_be_bytes([e, f, g, h]).into());
            needs.numbers.push(i16::from_be_bytes([i, j]));
        }
        if !leaf.types.contains(&found) {
            return Err(crate::Error::Type {
                name: self.name,
                column: *column,
                wanted: *leaf
                    .types
                    .first()
                    .ok_or(crate::Error::Broken("empty column type list"))?,
                found,
            });
        }
        *rest = tail;
        Ok(())
    }
}
