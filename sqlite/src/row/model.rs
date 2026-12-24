use crate::{conn::sealed::db, row::column};

#[derive(PartialEq, Eq)]
pub struct Model {
    pub name: &'static str,
    pub table: &'static str,
    pub columns: &'static [(&'static str, &'static [&'static str])],
}

impl Model {
    pub(crate) fn judge(
        &self,
        read: &column::Column,
        db: &db::Db,
        wrong: &mut Vec<crate::Refusal>,
    ) -> Result<(), crate::Error> {
        let table = self.table.replace('\'', "''");
        let nulls = db.texts(&format!(
            "SELECT x.name FROM pragma_table_list AS l, pragma_table_xinfo(l.name) AS x \
             WHERE l.schema = 'main' AND l.type = 'table' AND l.name = '{table}' COLLATE NOCASE \
             AND NOT x.\"notnull\" AND NOT x.pk"
        ))?;
        let columns = self.columns.iter();
        let mut names =
            columns.flat_map(|(prefix, names)| names.iter().map(move |name| (prefix, name)));
        let (mut at, mut within) = (0, 0);
        while let Ok(mark) = read.mark(at) {
            use cartel_core::sql::Mark;
            at += 1;
            let null = match mark {
                Mark::Whole(count) => {
                    within = within.max(count);
                    continue;
                }
                Mark::Leaf(_, null) => null,
            };
            let Some((prefix, name)) = names.next() else {
                return Ok(());
            };
            if within != 0 {
                within -= 1;
                continue;
            }
            let name = format!("{prefix}{name}");
            if !null && nulls.iter().any(|other| other.eq_ignore_ascii_case(&name)) {
                let table = self.table;
                wrong.push(crate::Refusal {
                    name: self.name,
                    sql: "",
                    why: format!(
                        "{table}.{name} may be NULL: say NOT NULL in the schema or Option in the model"
                    )
                    .into(),
                });
            }
        }
        Ok(())
    }
}
