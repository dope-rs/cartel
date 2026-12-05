/// One SQL program in a connection's compile-time statement catalog.
#[derive(Clone, Copy)]
pub struct Entry<'sql> {
    pub sql: &'sql str,
    pub parameters: usize,
    pub columns: usize,
}

/// Closed SQL program set accepted by a database.
pub trait Catalog {
    const STATEMENTS: &[Entry<'_>];
}

/// Exact static SQL shape of a catalog.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Shape {
    pub statements: usize,
    pub max_sql_bytes: usize,
}

impl Shape {
    pub const fn of<I: Catalog>() -> Self {
        const {
            let entries = I::STATEMENTS;
            let mut stmt: usize = 0;
            let mut max_sql: usize = 0;
            while stmt < entries.len() {
                let bytes = entries[stmt].sql.len();
                if max_sql < bytes {
                    max_sql = bytes;
                }
                stmt += 1;
            }
            Self {
                statements: entries.len(),
                max_sql_bytes: max_sql,
            }
        }
    }
}

pub(crate) fn validate<I: Catalog>() -> Result<(), crate::Error> {
    for (stmt, entry) in I::STATEMENTS.iter().enumerate() {
        let sql = entry.sql;
        if sql.trim().is_empty() || sql.as_bytes().contains(&0) {
            return Err(crate::Error::CatalogStatementSql { statement: stmt });
        }
    }
    Ok(())
}

/// Empty catalog used by connections that execute only transaction controls.
pub struct Empty;

impl Catalog for Empty {
    const STATEMENTS: &[Entry<'_>] = &[];
}
