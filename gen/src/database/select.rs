use crate::backend::Mode;
use crate::database::{Argument, Dialect, bindings::Bindings, model::Scope, one, reject, sql::Sql};
use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use std::{mem, ops::AddAssign};
use syn::punctuated::Punctuated;

pub(super) enum Write {
    Insert(Sql),
    Conflict(Sql),
    Final(Sql),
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
    pub(super) relation: Sql,
    pub(super) on: Sql,
}

#[derive(Default)]
pub(super) struct Source {
    pub(super) table: Option<Sql>,
    pub(super) compound: Option<Sql>,
    pub(super) joins: Vec<Join>,
}

#[derive(Default)]
pub(super) struct Group {
    pub(super) key: Option<(Sql, TokenStream)>,
    pub(super) having: Vec<Sql>,
    pub(super) mode: Option<Mode>,
}

pub(super) enum Lock {
    Update,
    Share,
}

#[derive(Default)]
pub(super) struct Page {
    pub(super) ordering: Vec<Sql>,
    pub(super) lock: Option<Lock>,
    pub(super) limit: Option<Sql>,
    pub(super) offset: Option<Sql>,
}

#[derive(Default)]
pub(super) struct Select {
    pub(super) terminal: Option<(Mode, proc_macro2::Span)>,
    pub(super) source: Source,
    pub(super) group: Group,
    pub(super) page: Page,
    pub(super) fields: Vec<Sql>,
    pub(super) distinct: Option<Sql>,
    pub(super) predicates: Vec<Sql>,
    pub(super) change: Option<Write>,
}

impl Select {
    pub(super) fn is_command(&self) -> bool {
        self.change.is_some() && self.fields.is_empty()
    }

    pub(super) fn try_full(
        &mut self,
        scope: &Scope<'_>,
        bindings: &Bindings,
        source: &impl ToTokens,
        reason: &str,
    ) -> syn::Result<Option<TokenStream>> {
        if self.terminal.is_some() || self.change.is_some() {
            return reject(source, reason);
        }
        let mut fields = self.fields.iter();
        if self.fields.is_empty() || scope.has_cols(&mut fields) && fields.as_slice().is_empty() {
            return Ok(None);
        }
        if !scope.is_import() {
            return reject(source, reason);
        }
        let mut expected = Vec::new();
        scope.columns(&mut expected, true);
        let root = bindings.root;
        let [actual, expected] = [&mut self.fields, &mut expected].map(|fields| {
            let mut sql = Sql::default();
            append(&mut sql, "", ",", fields.drain(..));
            sql.emit(root)
        });
        Ok(Some(quote! {
            let __columns: &str = #actual;
            if !#root::sql::Parts::is_equal(__columns.as_bytes(), (#expected).as_bytes()) {
                panic!(#reason);
            }
        }))
    }

    pub(super) fn admit(
        &mut self,
        checked: Option<TokenStream>,
        mut mapped: Option<Sql>,
        root: &TokenStream,
    ) {
        if let Some(check) = checked {
            if let Some(body) = self.source.compound.as_mut().or(mapped.as_mut()) {
                let text = body.emit(root);
                *body = Sql::fragment(quote!(const { #check #text }));
            } else {
                mapped = Some(Sql::fragment(quote!(const { #check __columns })));
            }
        }
        if let Some(sql) = mapped {
            self.fields.clear();
            self.fields.push(sql);
        }
    }

    pub(super) fn aggregate(
        &mut self,
        name: &str,
        args: &Punctuated<syn::Expr, syn::Token![,]>,
        scope: &Scope<'_>,
        binds: &mut Bindings,
        outer: &[Argument<'_>],
        expr: &syn::Expr,
    ) -> syn::Result<TokenStream> {
        let (sql, ty) = if name == "count" && args.is_empty() {
            (Sql::from("COUNT(*)"), quote!(i64))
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
        &mut self,
        mut sql: Sql,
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
            return reject(at, "write targets one base model");
        }
        for join in &mut self.source.joins {
            if !matches!((dialect, &join.kind), (Dialect::Postgres, JoinKind::Inner)) {
                return reject(at, "joined writes require PostgreSQL inner joins");
            }
            sql = sql + prefix + mem::take(&mut join.relation);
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
        self.change = Some(match (self.change.take(), name) {
            (Some(Write::Insert(mut sql)), "on_conflict") => {
                let (fields, body) = bindings.closure(one(args, at)?, &[scope], outer)?;
                sql += " ON CONFLICT (";
                if let syn::Expr::Tuple(tuple) = body
                    && tuple.attrs.is_empty()
                    && !tuple.elems.is_empty()
                {
                    let mut sep = "";
                    for key in &tuple.elems {
                        sql = sql + sep + fields.field(key)?.name(None);
                        sep = ",";
                    }
                } else {
                    sql += fields.field(body)?.name(None);
                }
                Write::Conflict(sql + ")")
            }
            (Some(Write::Insert(sql)), "on_conflict_do_nothing") if args.is_empty() => {
                Write::Final(sql + " ON CONFLICT DO NOTHING")
            }
            (Some(Write::Conflict(sql)), "do_nothing") if args.is_empty() => {
                Write::Final(sql + " DO NOTHING")
            }
            (Some(Write::Conflict(sql)), "do_update") => {
                let (fields, body) = bindings.closure(one(args, at)?, &[scope], outer)?;
                let mut set = Sql::default();
                bindings.writes::<false>(body, &fields, &mut set, None)?;
                Write::Final(sql + " DO UPDATE SET " + set)
            }
            _ => return reject(at, "invalid insert conflict clause"),
        });
        Ok(())
    }

    pub(super) fn arm(
        self,
        scope: &Scope<'_>,
        dialect: Dialect,
        expr: &syn::Expr,
        fields: Option<&[Sql]>,
    ) -> syn::Result<Sql> {
        if self.change.is_some() {
            return reject(expr, "set operands are reads");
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
        Ok(Sql::from("SELECT * FROM (") + sql + ") AS arm")
    }

    pub(super) fn sql(
        mut self,
        scope: &Scope<'_>,
        single: bool,
        dialect: Dialect,
        at: &syn::Expr,
        fields: Option<&[Sql]>,
    ) -> syn::Result<Sql> {
        let write = self.change.is_some();
        if self.page.lock.is_some()
            && (write
                || self.group.mode.is_some()
                || self.group.key.is_some()
                || self.distinct.is_some()
                || self.source.compound.is_some())
        {
            return reject(at, "row locks require a plain PostgreSQL select");
        }
        if write
            && (!self.page.ordering.is_empty()
                || self.page.limit.is_some()
                || self.page.offset.is_some())
        {
            return reject(at, "write bounds belong in the predicate");
        }
        if single && self.page.limit.is_some() {
            return reject(at, "one and first already bound the query to one row");
        }
        let mut sql = match self.change {
            Some(Write::Conflict(_)) => {
                return reject(at, "conflict target needs do_update or do_nothing");
            }
            Some(Write::Insert(sql) | Write::Final(sql)) => sql,
            None if let Some(sql) = self.source.compound => sql,
            None => {
                let mut sql = Sql::from("SELECT ");
                if let Some(distinct) = self.distinct {
                    sql = sql + distinct + " ";
                }
                if let Some(fields) = fields {
                    append(&mut sql, "", ",", fields);
                } else {
                    if self.fields.is_empty() {
                        scope.columns(&mut self.fields, true);
                    }
                    append(&mut sql, "", ",", mem::take(&mut self.fields));
                }
                sql = sql + " FROM " + self.source.table.map_or_else(|| scope.source(), Ok)?;
                for join in self.source.joins.drain(..) {
                    let keyword = match join.kind {
                        JoinKind::Inner => " INNER JOIN ",
                        JoinKind::Left => " LEFT JOIN ",
                        JoinKind::Right => " RIGHT JOIN ",
                        JoinKind::Full => " FULL JOIN ",
                        JoinKind::Lateral => " INNER JOIN LATERAL ",
                        JoinKind::LeftLateral => " LEFT JOIN LATERAL ",
                    };
                    sql = sql + keyword + join.relation + " ON " + join.on;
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
            sql = sql + " GROUP BY " + key;
        }
        append(&mut sql, " HAVING ", " AND ", self.group.having);
        append(&mut sql, " ORDER BY ", ",", self.page.ordering);
        match self.page.limit {
            Some(limit) => sql = sql + " LIMIT " + limit,
            None if single => sql += " LIMIT 1",
            None if matches!(dialect, Dialect::Sqlite) && self.page.offset.is_some() => {
                sql += " LIMIT -1";
            }
            None => {}
        }
        if let Some(offset) = self.page.offset {
            sql = sql + " OFFSET " + offset;
        }
        if let Some(lock) = self.page.lock {
            sql += match lock {
                Lock::Update => " FOR UPDATE",
                Lock::Share => " FOR SHARE",
            };
        }
        if write {
            append(&mut sql, " RETURNING ", ",", self.fields);
        }
        Ok(sql)
    }
}

pub(super) fn append<T>(sql: &mut Sql, prefix: &str, sep: &str, items: impl IntoIterator<Item = T>)
where
    Sql: AddAssign<T>,
{
    let mut next = prefix;
    for item in items {
        AddAssign::<&str>::add_assign(sql, next);
        *sql += item;
        next = sep;
    }
}
