use crate::backend::Mode;
use crate::database::{Argument, Dialect, bindings::Bindings, imported, model::Scope, one};
use quote::quote;
use std::mem;
use syn::punctuated::Punctuated;

pub(super) enum Write {
    Insert(String),
    Conflict(String),
    Final(String),
}

pub(super) enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Lateral,
    LeftLateral,
}

pub(super) struct Join {
    pub(super) kind: JoinKind,
    pub(super) relation: String,
    pub(super) on: String,
}

#[derive(Default)]
pub(super) struct Source {
    pub(super) table: Option<String>,
    pub(super) compound: Option<String>,
    pub(super) joins: Vec<Join>,
}

#[derive(Default)]
pub(super) struct Group {
    pub(super) key: Option<(String, proc_macro2::TokenStream)>,
    pub(super) having: Vec<String>,
    pub(super) mode: Option<Mode>,
}

pub(super) enum Lock {
    Update,
    Share,
}

#[derive(Default)]
pub(super) struct Page {
    pub(super) ordering: Vec<String>,
    pub(super) lock: Option<Lock>,
    pub(super) limit: Option<String>,
    pub(super) offset: Option<String>,
}

#[derive(Default)]
pub(super) struct Select {
    pub(super) terminal: Option<(Mode, proc_macro2::Span)>,
    pub(super) source: Source,
    pub(super) group: Group,
    pub(super) page: Page,
    pub(super) fields: Vec<String>,
    pub(super) distinct: Option<String>,
    pub(super) predicates: Vec<String>,
    pub(super) change: Option<Write>,
}

impl Select {
    pub(super) fn is_command(&self) -> bool {
        self.change.is_some() && self.fields.is_empty()
    }

    pub(super) fn is_full(&self, scope: &Scope<'_>, bindings: &mut Bindings, reason: &str) -> bool {
        if self.terminal.is_some() || self.change.is_some() {
            return false;
        }
        let mut fields = self.fields.iter();
        if self.fields.is_empty() || scope.has_cols(&mut fields) && fields.as_slice().is_empty() {
            return true;
        }
        if !scope.is_import() {
            return false;
        }
        let mut expected = Vec::new();
        scope.columns(&mut expected, true);
        let root = bindings.root;
        let actual = imported::sql(&self.fields.join(","), bindings);
        let expected = imported::sql(&expected.join(","), bindings);
        bindings.checks.extend(quote!(assert!(#root::sql::Parts::is_equal((#actual).as_bytes(), (#expected).as_bytes()), #reason);));
        true
    }

    pub(super) fn aggregate(
        &mut self,
        name: &str,
        args: &Punctuated<syn::Expr, syn::Token![,]>,
        scope: &Scope<'_>,
        binds: &mut Bindings,
        outer: &[Argument<'_>],
        expr: &syn::Expr,
    ) -> syn::Result<proc_macro2::TokenStream> {
        let (sql, ty) = if name == "count" && args.is_empty() {
            ("COUNT(*)".to_owned(), quote!(i64))
        } else {
            let (fields, body) = binds.closure(one(args, expr)?, &[scope], outer)?;
            fields.aggregate(name, body, binds)?
        };
        self.fields.clear();
        let shape = if let Some((key, key_ty)) = &self.group.key {
            self.fields.push(key.clone());
            self.group.mode = Some(Mode::All);
            quote!((#key_ty, #ty))
        } else {
            self.group.mode = Some(match binds.dialect {
                Dialect::Postgres => Mode::One,
                Dialect::Sqlite => Mode::Value,
            });
            ty
        };
        self.fields.push(sql);
        Ok(shape)
    }
    pub(super) fn mutate(
        &self,
        mut sql: String,
        mut prefix: &str,
        dialect: Dialect,
        at: &syn::Expr,
    ) -> syn::Result<Write> {
        if self.source.table.is_some()
            || self.change.is_some()
            || self.group.key.is_some()
            || self.group.mode.is_some()
            || self.distinct.is_some()
        {
            return Err(syn::Error::new_spanned(at, "write targets one base model"));
        }
        for join in &self.source.joins {
            if !matches!((dialect, &join.kind), (Dialect::Postgres, JoinKind::Inner)) {
                return Err(syn::Error::new_spanned(
                    at,
                    "joined writes require PostgreSQL inner joins",
                ));
            }
            sql.extend([prefix, &join.relation]);
            prefix = ",";
        }
        Ok(Write::Final(sql))
    }

    pub(super) fn conflict(
        &mut self,
        name: &str,
        args: &Punctuated<syn::Expr, syn::Token![,]>,
        scope: &Scope<'_>,
        bindings: &mut Bindings,
        outer: &[Argument<'_>],
        at: &syn::Expr,
    ) -> syn::Result<()> {
        let change = match (self.change.take(), name) {
            (Some(Write::Insert(mut sql)), "on_conflict") => {
                let (fields, body) = bindings.closure(one(args, at)?, &[scope], outer)?;
                sql.push_str(" ON CONFLICT (");
                if let syn::Expr::Tuple(tuple) = body
                    && tuple.attrs.is_empty()
                    && !tuple.elems.is_empty()
                {
                    let mut sep = "";
                    for key in &tuple.elems {
                        sql.extend([sep, &fields.field(key)?.name()]);
                        sep = ",";
                    }
                } else {
                    sql.push_str(&fields.field(body)?.name());
                }
                sql.push(')');
                Write::Conflict(sql)
            }
            (Some(Write::Insert(mut sql)), "on_conflict_do_nothing") if args.is_empty() => {
                sql.push_str(" ON CONFLICT DO NOTHING");
                Write::Final(sql)
            }
            (Some(Write::Conflict(mut sql)), "do_nothing") if args.is_empty() => {
                sql.push_str(" DO NOTHING");
                Write::Final(sql)
            }
            (Some(Write::Conflict(mut sql)), "do_update") => {
                let (fields, body) = bindings.closure(one(args, at)?, &[scope], outer)?;
                let mut set = String::new();
                bindings.writes::<false>(body, &fields, &mut set, None)?;
                sql.push_str(" DO UPDATE SET ");
                sql.push_str(&set);
                Write::Final(sql)
            }
            _ => {
                return Err(syn::Error::new_spanned(
                    at,
                    "invalid insert conflict clause",
                ));
            }
        };
        self.change = Some(change);
        Ok(())
    }

    pub(super) fn arm(
        self,
        scope: &Scope<'_>,
        dialect: Dialect,
        expr: &syn::Expr,
        fields: Option<&[String]>,
    ) -> syn::Result<String> {
        if self.change.is_some() {
            return Err(syn::Error::new_spanned(expr, "set operands are reads"));
        }
        let nest = self.page.lock.is_some()
            || self.source.compound.is_some()
            || !self.page.ordering.is_empty()
            || self.page.limit.is_some()
            || self.page.offset.is_some();
        let sql = self.sql(scope, false, dialect, expr, fields)?;
        if !nest {
            return Ok(sql);
        }
        Ok(["SELECT * FROM (", &sql, ") AS arm"].concat())
    }

    pub(super) fn sql(
        mut self,
        scope: &Scope<'_>,
        single: bool,
        dialect: Dialect,
        at: &syn::Expr,
        fields: Option<&[String]>,
    ) -> syn::Result<String> {
        let write = self.change.is_some();
        if self.page.lock.is_some()
            && (write
                || self.group.mode.is_some()
                || self.group.key.is_some()
                || self.distinct.is_some()
                || self.source.compound.is_some())
        {
            return Err(syn::Error::new_spanned(
                at,
                "row locks require a plain PostgreSQL select",
            ));
        }
        if write
            && (!self.page.ordering.is_empty()
                || self.page.limit.is_some()
                || self.page.offset.is_some())
        {
            return Err(syn::Error::new_spanned(
                at,
                "write bounds belong in the predicate",
            ));
        }
        let limit = match (single, self.page.limit.as_deref()) {
            (true, None) => Some("1"),
            (true, Some(_)) => {
                return Err(syn::Error::new_spanned(
                    at,
                    "one and first already bound the query to one row",
                ));
            }
            (false, None) if matches!(dialect, Dialect::Sqlite) && self.page.offset.is_some() => {
                Some("-1")
            }
            (_, limit) => limit,
        };
        let mut sql = match self.change {
            Some(Write::Conflict(_)) => {
                return Err(syn::Error::new_spanned(
                    at,
                    "conflict target needs do_update or do_nothing",
                ));
            }
            Some(Write::Insert(sql) | Write::Final(sql)) => sql,
            None if let Some(sql) = self.source.compound => sql,
            None => {
                let mut sql = String::from("SELECT ");
                if let Some(distinct) = self.distinct {
                    sql.push_str(&distinct);
                    sql.push(' ');
                }
                if let Some(fields) = fields {
                    append(&mut sql, "", ",", fields);
                } else {
                    if self.fields.is_empty() {
                        scope.columns(&mut self.fields, true);
                    }
                    append(&mut sql, "", ",", mem::take(&mut self.fields));
                }
                sql.push_str(" FROM ");
                sql.push_str(&self.source.table.unwrap_or_else(|| scope.source()));
                for join in self.source.joins.drain(..) {
                    let keyword = match join.kind {
                        JoinKind::Inner => " INNER JOIN ",
                        JoinKind::Left => " LEFT JOIN ",
                        JoinKind::Right => " RIGHT JOIN ",
                        JoinKind::Full => " FULL JOIN ",
                        JoinKind::Lateral => " INNER JOIN LATERAL ",
                        JoinKind::LeftLateral => " LEFT JOIN LATERAL ",
                    };
                    sql.extend([keyword, &join.relation, " ON ", &join.on]);
                }
                sql
            }
        };
        append(
            &mut sql,
            " WHERE ",
            " AND ",
            self.predicates
                .into_iter()
                .chain(self.source.joins.into_iter().map(|join| join.on)),
        );
        if let Some((key, _)) = self.group.key {
            sql.push_str(" GROUP BY ");
            sql.push_str(&key);
        }
        append(&mut sql, " HAVING ", " AND ", self.group.having);
        append(&mut sql, " ORDER BY ", ",", self.page.ordering);
        if let Some(limit) = limit {
            sql.push_str(" LIMIT ");
            sql.push_str(limit);
        }
        if let Some(offset) = &self.page.offset {
            sql.push_str(" OFFSET ");
            sql.push_str(offset);
        }
        if let Some(lock) = self.page.lock {
            sql.push_str(match lock {
                Lock::Update => " FOR UPDATE",
                Lock::Share => " FOR SHARE",
            });
        }
        if write {
            append(&mut sql, " RETURNING ", ",", self.fields);
        }
        Ok(sql)
    }
}

pub(super) fn append(
    sql: &mut String,
    prefix: &str,
    sep: &str,
    items: impl IntoIterator<Item: AsRef<str>>,
) {
    let mut next = prefix;
    for item in items {
        sql.push_str(next);
        sql.push_str(item.as_ref());
        next = sep;
    }
}
