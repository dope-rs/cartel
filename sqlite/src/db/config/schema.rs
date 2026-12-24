use crate::conn::sealed::db;

type Steps = &'static [&'static str];

/// the version of the file that the program needs, and the steps to it from the versions before
pub struct Schema {
    version: i32,
    steps: &'static [(i32, Steps)],
}

/// the steps from the version of a file to that of the program
pub(crate) struct Upgrade {
    version: i32,
    steps: Steps,
}

impl Schema {
    pub const fn new(version: i32, steps: &'static [(i32, Steps)]) -> Self {
        let mut paths = steps;
        while let [(from, sql), rest @ ..] = paths {
            assert!(
                *from != version,
                "Remove the migration from the target version."
            );
            let mut other = rest;
            while let [(next, _), tail @ ..] = other {
                assert!(
                    *from != *next,
                    "Provide only one migration per starting version."
                );
                other = tail;
            }
            let mut batch = *sql;
            while let [text, tail @ ..] = batch {
                use crate::{Stmt, sql::Told};
                Told::check(Stmt::refusal(text, true));
                batch = tail;
            }
            paths = rest;
        }
        Self { version, steps }
    }

    pub(super) fn version(db: &db::Db) -> Result<i32, crate::Error> {
        Ok(db.integer("user_version", "PRAGMA main.user_version")? as i32)
    }

    pub(super) fn upgrade(
        &self,
        current: i32,
        access: crate::Access,
    ) -> Result<Option<Upgrade>, crate::Error> {
        let version = self.version;
        if current == version {
            return Ok(None);
        }
        let mut steps = self.steps.iter();
        match steps.find(|step| step.0 == current) {
            Some(&(_, steps)) if !matches!(access, crate::Access::ReadOnly) => {
                Ok(Some(Upgrade { version, steps }))
            }
            _ => Err(crate::Error::Version(current)),
        }
    }
}

impl Upgrade {
    const NAME: &str = "migrations";

    pub(super) fn run(&self, db: &db::Db) -> Result<(), crate::Error> {
        for sql in self.steps {
            if let Err(error) = db.exec(sql) {
                let list = vec![error.refusal(Self::NAME, sql)?];
                return Err(crate::Error::Refused(list.into()));
            }
        }
        db.exec(&format!("PRAGMA main.user_version={}", self.version))
    }

    pub(crate) fn check(db: &db::Db) -> Result<(), crate::Error> {
        const CHECK: &str = "SELECT format('%s: %s%s no parent in %s', \"table\", \
             coalesce('row ' || min(rowid), 'a row'), \
             iif(count(*) > 1, format(' and %d more have', count(*) - 1), ' has'), parent) \
             FROM pragma_foreign_key_check GROUP BY \"table\", parent, fkid";
        let list: Vec<_> = match db.texts(CHECK) {
            Ok(rows) => {
                use crate::Refusal;
                let (name, sql) = (Self::NAME, "");
                let rows = rows.into_iter().map(String::into_boxed_str);
                rows.map(|why| Refusal { name, sql, why }).collect()
            }
            Err(error) => vec![error.refusal(Self::NAME, "PRAGMA foreign_key_check")?],
        };
        if list.is_empty() {
            Ok(())
        } else {
            Err(crate::Error::Refused(list.into()))
        }
    }
}
