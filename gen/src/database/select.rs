use crate::backend::Mode;
use crate::database::{Dialect, model::Scope};

#[derive(Default)]
pub(super) struct Select {
    pub(super) fields: Vec<String>,
    pub(super) joins: Vec<String>,
    pub(super) predicates: Vec<String>,
    pub(super) ordering: Vec<String>,
    pub(super) limit: Option<String>,
    pub(super) offset: Option<String>,
    pub(super) change: Option<String>,
    pub(super) returning: bool,
}

impl Select {
    pub(super) fn sql(
        self,
        scope: &Scope<'_>,
        mode: Mode,
        dialect: Dialect,
        at: &syn::Expr,
    ) -> syn::Result<String> {
        if self.change.is_some()
            && (!self.ordering.is_empty() || self.limit.is_some() || self.offset.is_some())
        {
            return Err(syn::Error::new_spanned(
                at,
                "write bounds belong in the predicate",
            ));
        }
        let single = matches!(
            mode,
            Mode::One | Mode::First | Mode::Value | Mode::OptionalValue
        );
        let sqlite = matches!(dialect, Dialect::Sqlite);
        if sqlite && self.offset.is_some() && self.limit.is_none() && !single {
            return Err(syn::Error::new_spanned(
                at,
                "SQLite offset requires a limit",
            ));
        }
        let limit = if single && self.change.is_none() {
            if self.limit.is_some() {
                return Err(syn::Error::new_spanned(
                    at,
                    "one and first already bound the query to one row",
                ));
            }
            Some("1")
        } else {
            self.limit.as_deref()
        };
        let mut sql = self
            .change
            .unwrap_or_else(|| format!("SELECT {} FROM {}", self.fields.join(","), scope.source()));
        if !self.joins.is_empty() {
            sql.push(' ');
            sql.push_str(&self.joins.join(" "));
        }
        if !self.predicates.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&self.predicates.join(" AND "));
        }
        if !self.ordering.is_empty() {
            sql.push_str(" ORDER BY ");
            sql.push_str(&self.ordering.join(","));
        }
        if let Some(limit) = limit {
            sql.push_str(" LIMIT ");
            sql.push_str(limit);
        }
        if let Some(offset) = &self.offset {
            sql.push_str(" OFFSET ");
            sql.push_str(offset);
        }
        if self.returning {
            sql.push_str(" RETURNING ");
            if sqlite {
                sql.push_str(
                    &self
                        .fields
                        .iter()
                        .map(|field| {
                            field
                                .split_once('.')
                                .map_or(field.as_str(), |(_, column)| column)
                        })
                        .collect::<Vec<_>>()
                        .join(","),
                );
            } else {
                sql.push_str(&self.fields.join(","));
            }
        }
        Ok(sql)
    }
}
