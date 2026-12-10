/// One SQL program in a connection's compile-time statement catalog.
#[derive(Clone, Copy)]
pub struct Entry<'sql> {
    pub sql: &'sql str,
    pub parameters: usize,
    pub columns: usize,
    pub(crate) read_first: bool,
}

impl<'sql> Entry<'sql> {
    pub const fn new(sql: &'sql str, params: usize, columns: usize) -> Self {
        Self {
            sql,
            parameters: params,
            columns,
            read_first: false,
        }
    }

    /// Stop first-row outputs at the first row, skipping subsequent rows and errors.
    /// Installation requires a read-only native statement.
    pub const fn read_first(self) -> Self {
        Self {
            read_first: true,
            ..self
        }
    }
}

/// Closed SQL program set accepted by a database.
pub trait Catalog {
    const STATEMENTS: &[Entry<'_>];
    const SCHEMA: Option<&crate::Schema<'_>> = None;
}

/// Exact static SQL shape of a catalog.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Shape {
    pub statements: usize,
    pub max_sql_bytes: usize,
}

impl Shape {
    pub const fn try_of<I: Catalog>() -> Result<Self, crate::Error> {
        const { Self::new(I::STATEMENTS) }
    }

    const fn new(entries: &[Entry<'_>]) -> Result<Self, crate::Error> {
        let mut stmt = 0;
        let mut max_sql = 0;
        while stmt < entries.len() {
            let sql = entries[stmt].sql;
            if is_blank(sql) || crate::sys::Sql::check_nul(sql.as_bytes()).is_err() {
                return Err(crate::Error::CatalogStatementSql { statement: stmt });
            }
            if max_sql < sql.len() {
                max_sql = sql.len();
            }
            stmt += 1;
        }
        Ok(Self {
            statements: entries.len(),
            max_sql_bytes: max_sql,
        })
    }
}

const fn is_blank(sql: &str) -> bool {
    let mut bytes = sql.as_bytes();
    while let [lead, tail @ ..] = bytes {
        let mut scalar = (*lead & (0x7f >> lead.leading_ones())) as u32;
        bytes = tail;
        while let [next @ 0x80..=0xbf, tail @ ..] = bytes {
            scalar = (scalar << 6) | (*next & 0x3f) as u32;
            bytes = tail;
        }
        if !matches!(char::from_u32(scalar), Some(ch) if ch.is_whitespace()) {
            return false;
        }
    }
    true
}

/// Empty catalog used by connections that execute only transaction controls.
pub struct Empty;

impl Catalog for Empty {
    const STATEMENTS: &[Entry<'_>] = &[];
}
