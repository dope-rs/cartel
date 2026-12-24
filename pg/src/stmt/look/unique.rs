use crate::{sql, stmt::look, value};
use o3::data::bytes::write;

/// is what a write compares a whole unique key of a plain table, and what it answers never NULL
pub(crate) struct Unique;

impl crate::Query for Unique {
    type Model = ();
    type Params<'a> = (
        &'a [i16],
        (
            &'a [i64],
            (
                &'a [i16],
                (Option<&'a str>, (&'a [&'a str], (&'a [i64], ()))),
            ),
        ),
    );
    type Answer = sql::Own<sql::One<Option<String>>>;

    const INDEX: usize = 0;
    const NAME: &str = "cartel proof";
    const CALLS: Option<crate::Calls> = Some(crate::Calls::Read);
    const SQL: &str = r#"
SELECT coalesce(
  CASE WHEN pg_catalog.current_setting('server_encoding') = 'SQL_ASCII'
         THEN 'a text of this database may be no UTF-8'
       WHEN pg_catalog.current_setting('standard_conforming_strings') = 'off'
         THEN 'standard_conforming_strings is off'
       WHEN 'pg_catalog' <> (
         SELECT s FROM unnest(pg_catalog.current_schemas(true)) WITH ORDINALITY AS c(s, at)
          WHERE s NOT LIKE 'pg\_temp%' ORDER BY at LIMIT 1)
         THEN 'pg_catalog does not stand first in the search_path'
       WHEN NOT EXISTS (
         SELECT FROM pg_catalog.pg_class t
          WHERE t.oid = pg_catalog.to_regclass($4) AND NOT t.relhasrules
            AND (t.relkind = 'r' AND NOT t.relhassubclass
              OR t.relkind = 'p' AND NOT EXISTS (
                SELECT FROM pg_catalog.pg_partition_tree(t.oid) p
                  JOIN pg_catalog.pg_class f ON f.oid = p.relid AND f.relkind = 'f')))
         THEN $4 || ' is no plain table' END,
  (SELECT 'column ' || min(c.at) || ' may be NULL'
     FROM unnest($1, $2, $3) AS c(at, rel, num)
     LEFT JOIN pg_catalog.pg_attribute a
       ON a.attrelid = c.rel::pg_catalog.oid AND a.attnum = c.num
      AND a.attrelid = pg_catalog.to_regclass($4) AND a.attnotnull
      AND NOT EXISTS (
        SELECT FROM pg_catalog.pg_constraint n
         WHERE n.conrelid = a.attrelid AND n.contype = 'n' AND a.attnum = ANY (n.conkey)
           AND NOT n.convalidated)
    WHERE a.attnum IS NULL
   HAVING count(*) > 0),
  CASE WHEN pg_catalog.cardinality($5) > 0 AND NOT EXISTS (
    SELECT FROM pg_catalog.pg_index i
     WHERE i.indrelid = pg_catalog.to_regclass($4)
       AND i.indisunique AND i.indisvalid AND i.indimmediate
       AND i.indpred IS NULL AND i.indexprs IS NULL
       AND NOT EXISTS (
         SELECT FROM unnest(i.indkey::pg_catalog.int2[], i.indcollation::pg_catalog.oid[])
                WITH ORDINALITY AS k(num, coll, at)
           JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.num
          WHERE k.at <= i.indnkeyatts AND NOT EXISTS (
            SELECT FROM unnest($5, $6) AS v(name, type)
             WHERE (pg_catalog.parse_ident(v.name))[1] = a.attname AND k.coll = a.attcollation
               AND (v.type IN (0, a.atttypid::pg_catalog.int8)
                 OR v.type IN (20, 21, 23) AND a.atttypid IN (20, 21, 23)
                 OR v.type = 25 AND a.atttypid IN (1042, 1043)))))
  THEN pg_catalog.array_to_string($5, ', ') || ' is no unique key of ' || $4 END)"#;
}

pub(crate) struct Asked {
    pub(crate) stmt: &'static crate::Stmt,
    pub(crate) ask: &'static look::Terms,
    pub(crate) index: u16,
    pub(crate) needs: look::Needs,
}

impl Asked {
    pub(crate) fn bind(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        use crate::stmt::frame::Frame;
        let &look::Terms { table, keys, .. } = self.ask;
        let mut names = Vec::with_capacity(keys.len());
        let mut types = Vec::with_capacity(keys.len());
        for &(name, value) in keys {
            names.push(name);
            types.push(i64::from(self.stmt.types.at(value)));
        }
        let look::Needs {
            columns,
            tables,
            numbers,
        } = &self.needs;
        Frame::<Unique>::bind(
            &(
                columns,
                (tables, (numbers, (table, (&names, (&types, ()))))),
            ),
            out,
        )
    }
}
