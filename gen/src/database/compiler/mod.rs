use crate::backend::{self, Mode};
use crate::database::{
    Dialect,
    bindings::{self, Bindings},
    model::{self, Model, Scope},
    one,
    select::{Lock, Select, Write},
};
use crate::dialect::pg;
use proc_macro2::TokenStream;
use quote::quote;
use std::mem;

mod bulk;
mod expr;
mod source;
use source::Origin;

pub(super) struct Compiler<'a> {
    models: &'a [Model],
    bindings: Bindings,
    select: Select,
    ctes: Vec<(syn::Ident, &'a Model, String)>,
}

impl<'a> Compiler<'a> {
    pub(super) fn compile(
        models: &'a [Model],
        owner: &syn::Ident,
        dialect: Dialect,
        root: &TokenStream,
        fun: &mut syn::ImplItemFn,
        proofs: &mut TokenStream,
    ) -> syn::Result<backend::Query> {
        let sig = &mut fun.sig;
        let (params, names) = backend::Parameters::parse(sig, &fun.attrs)?;
        let output: syn::Type = match mem::replace(&mut sig.output, syn::ReturnType::Default) {
            syn::ReturnType::Default => syn::parse_quote!(()),
            syn::ReturnType::Type(_, ty) => *ty,
        };
        let [locals @ .., syn::Stmt::Expr(expr, None)] = fun.block.stmts.as_slice() else {
            return Err(syn::Error::new_spanned(
                &fun.block,
                "a query is one typed expression",
            ));
        };
        let mut this = Self {
            models,
            bindings: Bindings {
                params,
                checks: TokenStream::new(),
                dialect,
                fragments: Vec::new(),
            },
            select: Select::default(),
            ctes: Vec::new(),
        };
        let origin = Origin {
            owner,
            outer: &[],
            base: 0,
        };
        let result =
            source::declare(&mut this, locals, origin).and_then(|()| this.query(expr, origin));
        let checks = this.bindings.checks;
        proofs.extend(quote!(const _: () = { #checks };));
        let (scope, shape, mode) = result?;
        let mode = match mode {
            Some(mode) => mode,
            None if let Some(mode) = this.select.group.mode => mode,
            None if this.select.change.is_some() && !this.select.returning => Mode::Command,
            None => {
                return Err(syn::Error::new_spanned(
                    expr,
                    "query requires a result mode",
                ));
            }
        };
        let mut sql = this.select.sql(&scope, mode, dialect, expr)?;
        if !this.ctes.is_empty() {
            let ctes = this
                .ctes
                .into_iter()
                .map(|(id, _model, query)| {
                    format!("{} AS ({query})", model::ident(&crate::ext::name(&id)))
                })
                .collect::<Vec<_>>()
                .join(",");
            sql = format!("WITH {ctes} {sql}");
        }
        let row = backend::Query::row(output, mode, root, owner);
        if !matches!(mode, Mode::Command | Mode::Required) {
            let decode = dialect.row();
            let desc = if matches!(mode, Mode::Scalar) {
                quote!(::core::option::Option<L::Description>)
            } else {
                quote!(L::Description)
            };
            proofs.extend(quote!(const _: () = {
                fn projection<L: #decode, R: #decode<Description = #desc>>() {}
                let _ = projection::<#row, #shape>;
            };));
        }
        let sql = match dialect {
            Dialect::Postgres => pg::sql(&sql, &this.bindings.fragments),
            Dialect::Sqlite => quote!(#sql),
        };
        Ok(backend::Query {
            params: this.bindings.params,
            sql,
            row,
            mode,
            names,
        })
    }

    fn query(
        &mut self,
        expr: &syn::Expr,
        origin: Origin<'_>,
    ) -> syn::Result<(Scope<'a>, TokenStream, Option<Mode>)> {
        if let Some(id) = crate::ext::expr_ident(expr)
            && let Some((_, model, _)) = self.ctes.iter().find(|cte| cte.0 == *id)
        {
            let scope = Scope::Model(model, origin.base, false);
            self.select.source.table = Some(format!(
                "{} AS q{}",
                model::ident(&crate::ext::name(id)),
                origin.base
            ));
            let shape = scope.columns(&mut self.select.fields, true);
            return Ok((scope, shape, None));
        }
        let (scope, mut shape, mode, name, args, types) = match expr {
            syn::Expr::MethodCall(call) if call.attrs.is_empty() => {
                if call.method == "update"
                    && let syn::Expr::Call(input) = &*call.receiver
                {
                    let (table, method) = source::operation(input)?;
                    if method.ident == "filter_each" {
                        return bulk::update(self, origin, table, method, input, call);
                    }
                }
                let (scope, shape, mode) = self.query(&call.receiver, origin)?;
                (
                    scope,
                    shape,
                    mode,
                    call.method.to_string(),
                    &call.args,
                    call.turbofish.as_ref(),
                )
            }
            syn::Expr::Call(call) if call.attrs.is_empty() => {
                let (table, method) = source::operation(call)?;
                let name = method.ident.to_string();
                if !matches!(
                    name.as_str(),
                    "filter"
                        | "select"
                        | "join"
                        | "left_join"
                        | "right_join"
                        | "full_join"
                        | "lateral_join"
                        | "lateral_left_join"
                        | "all"
                        | "insert"
                        | "insert_from"
                        | "insert_each"
                        | "count"
                        | "group_by"
                        | "distinct"
                        | "distinct_on"
                        | "sum"
                        | "min"
                        | "max"
                        | "avg"
                ) {
                    return Err(syn::Error::new_spanned(
                        method,
                        "unsupported initial model operation",
                    ));
                }
                let scope = source::model(self, &table.ident, origin.owner, origin.base)?;
                let shape = scope.columns(&mut self.select.fields, true);
                let types = match &method.arguments {
                    syn::PathArguments::None => None,
                    syn::PathArguments::AngleBracketed(types) => Some(types),
                    other => {
                        return Err(syn::Error::new_spanned(
                            other,
                            "model operation type arguments",
                        ));
                    }
                };
                (scope, shape, None, name, &call.args, types)
            }
            _ => {
                return Err(syn::Error::new_spanned(
                    expr,
                    "expected a typed query expression",
                ));
            }
        };
        if mode.is_some() {
            return Err(syn::Error::new_spanned(expr, "result mode ends the query"));
        }
        let join = matches!(
            name.as_str(),
            "join"
                | "left_join"
                | "right_join"
                | "full_join"
                | "lateral_join"
                | "lateral_left_join"
        );
        if types.is_some() && !join {
            return Err(syn::Error::new_spanned(
                expr,
                "only join names a model type",
            ));
        }
        let set = match name.as_str() {
            "union" => Some("UNION"),
            "union_all" => Some("UNION ALL"),
            "except" => Some("EXCEPT"),
            "except_all" if matches!(self.bindings.dialect, Dialect::Postgres) => {
                Some("EXCEPT ALL")
            }
            "intersect_all" if matches!(self.bindings.dialect, Dialect::Postgres) => {
                Some("INTERSECT ALL")
            }
            "intersect" => Some("INTERSECT"),
            _ => None,
        };
        if let Some(op) = set {
            let right = one(args, expr)?;
            let left = mem::take(&mut self.select);
            let fields = left.fields.clone();
            let left = left.arm(&scope, self.bindings.dialect, expr)?;
            let (other, right_ty, mode) = self.query(right, origin)?;
            if mode.is_some() {
                return Err(syn::Error::new_spanned(
                    right,
                    "set operands are unfinished reads",
                ));
            }
            let right = mem::take(&mut self.select).arm(&other, self.bindings.dialect, right)?;
            self.bindings
                .checks
                .extend(bindings::same(&shape, &right_ty, expr));
            self.select.source.compound = Some(format!("{left} {op} {right}"));
            self.select.fields = fields;
            return Ok((scope, shape, None));
        }
        if self.select.source.compound.is_some()
            && !matches!(name.as_str(), "order_by" | "limit" | "offset")
            && Mode::named(&name).is_none()
        {
            return Err(syn::Error::new_spanned(
                expr,
                "use a CTE to query a compound result",
            ));
        }
        let command = self.select.change.is_some() && !self.select.returning;
        if command
            != matches!(
                name.as_str(),
                "returning"
                    | "required"
                    | "on_conflict"
                    | "do_update"
                    | "do_nothing"
                    | "on_conflict_do_nothing"
            )
        {
            return Err(syn::Error::new_spanned(
                expr,
                "only a write may be followed by returning or required",
            ));
        }
        match name.as_str() {
            "distinct" if args.is_empty() => {
                self.select.distinct = Some("DISTINCT".into());
            }
            "distinct_on" if matches!(self.bindings.dialect, Dialect::Postgres) => {
                let (fields, body) =
                    self.bindings
                        .closure(one(args, expr)?, &scope, None, origin.outer)?;
                let mut keys = Vec::new();
                expr::project(self, origin, &fields, body, &mut keys)?;
                self.select.distinct = Some(format!("DISTINCT ON ({})", keys.join(",")));
            }
            "for_update" | "for_share"
                if args.is_empty() && matches!(self.bindings.dialect, Dialect::Postgres) =>
            {
                let lock = if name == "for_update" {
                    Lock::Update
                } else {
                    Lock::Share
                };
                if self.select.page.lock.replace(lock).is_some() {
                    return Err(syn::Error::new_spanned(expr, "duplicate row lock"));
                }
            }
            "group_by" => {
                let (fields, body) =
                    self.bindings
                        .closure(one(args, expr)?, &scope, None, origin.outer)?;
                let (key, ty) = fields.expression(body, &mut self.bindings)?;
                let ty = quote!(#ty);
                if self.select.group.key.replace((key, ty)).is_some() {
                    return Err(syn::Error::new_spanned(expr, "duplicate group_by"));
                }
            }
            "having" if self.select.group.key.is_some() => {
                let (mut fields, body) =
                    self.bindings
                        .closure(one(args, expr)?, &scope, Some(&scope), origin.outer)?;
                fields.group = Some(fields.arguments.remove(1).0);
                let cond = expr::predicate(self, origin, body, &fields)?;
                self.select.group.having.push(cond);
            }
            "count" | "sum" | "min" | "max" | "avg" => {
                shape = self.select.aggregate(
                    &name,
                    args,
                    &scope,
                    &mut self.bindings,
                    origin.outer,
                    expr,
                )?;
            }
            "filter"
                if let syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Bool(value),
                    attrs,
                }) = one(args, expr)?
                    && attrs.is_empty() =>
            {
                if !value.value {
                    self.select.predicates.push("FALSE".to_owned());
                }
            }
            "filter" => {
                let (fields, body) =
                    self.bindings
                        .closure(one(args, expr)?, &scope, None, origin.outer)?;
                if !matches!(body, syn::Expr::Lit(syn::ExprLit {lit:syn::Lit::Bool(value), attrs}) if value.value && attrs.is_empty())
                {
                    let sql = expr::predicate(self, origin, body, &fields)?;
                    self.select.predicates.push(sql);
                }
            }
            "select" | "returning" => {
                let (mut fields, body) =
                    self.bindings
                        .closure(one(args, expr)?, &scope, None, origin.outer)?;
                if (name == "returning") != self.select.change.is_some() {
                    return Err(syn::Error::new_spanned(
                        expr,
                        "select reads a table; returning reads a write",
                    ));
                }
                fields.qualified =
                    name != "returning" || matches!(self.bindings.dialect, Dialect::Postgres);
                let mut columns = Vec::new();
                let row = expr::project(self, origin, &fields, body, &mut columns)?;
                self.select.fields = columns;
                self.select.returning = name == "returning";
                shape = row;
            }
            _ if join => {
                return source::join(
                    self,
                    origin,
                    (scope, shape),
                    &name,
                    types,
                    one(args, expr)?,
                    expr,
                );
            }
            "order_by" | "order_by_desc" => {
                let (fields, body) =
                    self.bindings
                        .closure(one(args, expr)?, &scope, None, origin.outer)?;
                let sql = if name == "order_by_desc" {
                    format!("{} DESC", fields.expression(body, &mut self.bindings)?.0)
                } else {
                    fields.order(body, &mut self.bindings)?
                };
                self.select.order(sql, body)?;
            }
            "limit" | "offset" => {
                let sql = self.bindings.count(one(args, expr)?, false)?;
                let bound = if name == "limit" {
                    &mut self.select.page.limit
                } else {
                    &mut self.select.page.offset
                };
                if bound.replace(sql).is_some() {
                    return Err(syn::Error::new_spanned(expr, "duplicate query bound"));
                }
            }
            "on_conflict" | "on_conflict_do_nothing" | "do_nothing" | "do_update" => {
                self.select.conflict(
                    &name,
                    args,
                    &scope,
                    &mut self.bindings,
                    origin.outer,
                    expr,
                )?;
            }
            "insert_from" if matches!(expr, syn::Expr::Call(_)) => {
                source::insert_from(self, &scope, args, origin, expr)?;
                return Ok((scope, quote!(()), None));
            }
            "insert" | "insert_each" | "update" => {
                let (fields, body) =
                    self.bindings
                        .closure(one(args, expr)?, &scope, None, origin.outer)?;
                let mut columns = String::new();
                let mut values = (name != "update").then(String::new);
                if name == "insert_each" {
                    if !matches!(self.bindings.dialect, Dialect::Postgres) {
                        return Err(syn::Error::new_spanned(
                            expr,
                            "insert_each requires PostgreSQL",
                        ));
                    }
                    self.bindings
                        .writes::<true>(body, &fields, &mut columns, values.as_mut())?;
                } else {
                    self.bindings
                        .writes::<false>(body, &fields, &mut columns, values.as_mut())?;
                }
                if (values.is_some() && !matches!(expr, syn::Expr::Call(_)))
                    || self.select.change.is_some()
                    || !self.select.source.joins.is_empty()
                {
                    return Err(syn::Error::new_spanned(expr, "write targets one model"));
                }
                let table = scope.source();
                self.select.change = Some(match values {
                    Some(values) if name == "insert_each" => Write::Insert(format!(
                        "INSERT INTO {table} ({columns}) SELECT * FROM UNNEST({values})"
                    )),
                    Some(values) => {
                        Write::Insert(format!("INSERT INTO {table} ({columns}) VALUES ({values})"))
                    }
                    None => Write::Final(format!("UPDATE {table} SET {columns}")),
                });
                self.select.fields.clear();
                return Ok((scope, quote!(()), None));
            }
            "delete" if args.is_empty() => {
                self.select.change = Some(Write::Final(format!("DELETE FROM {}", scope.source())));
                self.select.fields.clear();
                return Ok((scope, quote!(()), None));
            }
            _ => match Mode::named(&name) {
                Some(mode) if args.is_empty() && !matches!(mode, Mode::Command) => {
                    return Ok((scope, shape, Some(mode)));
                }
                _ => return Err(syn::Error::new_spanned(expr, "unsupported query operation")),
            },
        }
        Ok((scope, shape, None))
    }
}
