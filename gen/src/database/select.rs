use crate::backend::Mode;
use crate::database::{Argument, Dialect, bindings::Bindings, model::Scope, one};
use quote::quote;
use std::mem;
use syn::punctuated::Punctuated;

pub(super) enum Write {
    Insert(String),
    Conflict(String),
    Final(String),
}

#[derive(Default)]
pub(super) struct Source {
    pub(super) table: Option<String>,
    pub(super) compound: Option<String>,
    pub(super) joins: Vec<String>,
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
    pub(super) source: Source,
    pub(super) group: Group,
    pub(super) page: Page,
    pub(super) fields: Vec<String>,
    pub(super) distinct: Option<String>,
    pub(super) predicates: Vec<String>,
    pub(super) change: Option<Write>,
    pub(super) returning: bool,
}

impl Select {
    pub(super) fn is_full(&self, scope: &Scope<'_>, mode: Option<Mode>) -> bool {
        let mut fields = self.fields.iter();
        mode.is_none()
            && self.change.is_none()
            && scope.has_cols(&mut fields)
            && fields.as_slice().is_empty()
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
            let (fields, body) = binds.closure(one(args, expr)?, scope, None, outer)?;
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
    pub(super) fn order(&mut self, mut order: String, body: &syn::Expr) -> syn::Result<()> {
        if self.source.compound.is_some() {
            let (key, dir) = order
                .strip_suffix(" DESC")
                .map(|key| (key, " DESC"))
                .or_else(|| order.strip_suffix(" ASC").map(|key| (key, " ASC")))
                .unwrap_or((&order, ""));
            let index = self
                .fields
                .iter()
                .position(|field| field == key)
                .ok_or_else(|| {
                    syn::Error::new_spanned(body, "compound ordering uses a projected column")
                })?;
            order = format!("{}{dir}", index + 1);
        }
        self.page.ordering.push(order);
        Ok(())
    }
    pub(super) fn arm(
        self,
        scope: &Scope<'_>,
        dialect: Dialect,
        expr: &syn::Expr,
    ) -> syn::Result<String> {
        if self.change.is_some() {
            return Err(syn::Error::new_spanned(expr, "set operands are reads"));
        }
        let nest = self.page.lock.is_some()
            || self.source.compound.is_some()
            || !self.page.ordering.is_empty()
            || self.page.limit.is_some()
            || self.page.offset.is_some();
        let sql = self.sql(scope, Mode::All, dialect, expr)?;
        Ok(if nest {
            format!("SELECT * FROM ({sql}) AS arm")
        } else {
            sql
        })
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
                let (fields, body) = bindings.closure(one(args, at)?, scope, None, outer)?;
                let (_, key, _) = fields.field(body)?;
                sql.push_str(&format!(" ON CONFLICT ({key})"));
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
                let (fields, body) = bindings.closure(one(args, at)?, scope, None, outer)?;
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

    pub(super) fn sql(
        mut self,
        scope: &Scope<'_>,
        mode: Mode,
        dialect: Dialect,
        at: &syn::Expr,
    ) -> syn::Result<String> {
        if self.page.lock.is_some()
            && (self.change.is_some()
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
        if self.change.is_some()
            && (!self.page.ordering.is_empty()
                || self.page.limit.is_some()
                || self.page.offset.is_some())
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
        if sqlite && self.page.offset.is_some() && self.page.limit.is_none() && !single {
            return Err(syn::Error::new_spanned(
                at,
                "SQLite offset requires a limit",
            ));
        }
        let limit = if single && self.change.is_none() && self.group.mode.is_none() {
            if self.page.limit.is_some() {
                return Err(syn::Error::new_spanned(
                    at,
                    "one and first already bound the query to one row",
                ));
            }
            Some("1")
        } else {
            self.page.limit.as_deref()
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
                append(&mut sql, "", ",", mem::take(&mut self.fields));
                sql.push_str(" FROM ");
                sql.push_str(&self.source.table.unwrap_or_else(|| scope.source()));
                sql
            }
        };
        append(&mut sql, " ", " ", self.source.joins);
        append(&mut sql, " WHERE ", " AND ", self.predicates);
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
        if self.returning {
            append(&mut sql, " RETURNING ", ",", self.fields);
        }
        Ok(sql)
    }
}

fn append(sql: &mut String, prefix: &str, sep: &str, items: Vec<String>) {
    let mut next = prefix;
    for item in items {
        sql.push_str(next);
        sql.push_str(&item);
        next = sep;
    }
}
