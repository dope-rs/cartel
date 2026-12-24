use crate::{stmt::look, value};
use cartel_core::sql;
use o3::data::bytes::write;

/// which of these functions are this database's own, and write or give a set
pub(crate) struct Homes;

impl crate::Query for Homes {
    type Model = ();
    type Params<'a> = (&'a [&'a str], ());
    type Answer = sql::All<(String, String, bool, bool)>;

    const INDEX: usize = 0;
    const NAME: &str = "cartel calls";
    const CALLS: Option<crate::Calls> = Some(crate::Calls::Read);
    const SQL: &str = "
SELECT c.call, pg_catalog.format('%I.%I', s.nspname, p.proname),
       pg_catalog.bool_or(p.provolatile = 'v'), pg_catalog.bool_or(p.proretset)
  FROM unnest($1) AS c(call)
 CROSS JOIN pg_catalog.parse_ident(c.call) AS n(part)
  JOIN pg_catalog.pg_proc p
    ON p.proname = n.part[pg_catalog.cardinality(n.part)]::pg_catalog.name
  JOIN pg_catalog.pg_namespace s ON s.oid = p.pronamespace
 WHERE s.nspname <> 'pg_catalog' AND (p.provolatile = 'v' OR p.proretset)
   AND CASE pg_catalog.cardinality(n.part)
         WHEN 1 THEN pg_catalog.pg_function_is_visible(p.oid) ELSE s.nspname = n.part[1] END
 GROUP BY 1, 2 ORDER BY 1, 2";
}

impl Homes {
    pub(crate) fn bind(
        lists: &'static [&'static [crate::Stmt]],
        out: &mut write::Window<'_>,
    ) -> Result<(), value::Refused> {
        use crate::stmt::frame::Frame;
        let mut names = Vec::new();
        for stmt in lists.iter().copied().flatten() {
            names.extend_from_slice(stmt.look.calls());
        }
        names.sort_unstable();
        names.dedup();
        Frame::<Self>::bind(&(&names, ()), out)
    }
}

pub(crate) struct Home {
    call: String,
    pub(crate) name: Box<str>,
    is_wild: bool,
    is_set: bool,
}

impl Home {
    pub(crate) fn read(row: &[u8]) -> Result<Self, crate::Error> {
        use crate::{row::Fields, value::Cause};
        let mut fields = Fields(row);
        let mut next = || match fields.next().map_err(crate::Error::Own)? {
            Some(field) => Ok(field.bytes()),
            None => Err(crate::Error::Own(Cause::Null)),
        };
        Ok(Self {
            call: String::from_utf8_lossy(next()?).into(),
            name: String::from_utf8_lossy(next()?).into(),
            is_wild: next()? == [1],
            is_set: next()? == [1],
        })
    }

    pub(crate) fn wild<'a>(
        homes: &'a [Self],
        calls: &'static [&'static str],
    ) -> Option<(&'static str, &'a Self)> {
        let mut homes = homes.iter().filter(|home| home.is_wild);
        homes.find_map(|home| Some((*calls.iter().find(|call| **call == home.call)?, home)))
    }

    pub(crate) fn why(homes: &[Self], ask: &look::Terms) -> Option<String> {
        let mut sets = homes.iter().filter(|home| ask.is_one && home.is_set);
        if let Some(home) = sets.find(|home| ask.calls.contains(&&*home.call)) {
            return Some(format!("{}() may give more than one row", home.name));
        }
        let (_, home) = Self::wild(homes, ask.calls).filter(|_home| ask.is_least)?;
        let name = &home.name;
        Some(format!("what {name}() has done stays when it meets no row"))
    }
}
