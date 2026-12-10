use crate::backend::{self, Mode};
use crate::database::{
    Dialect, Models,
    bindings::{self, Bindings},
    fields::ordering,
    imported,
    model::{Model, Scope},
    one,
    select::{JoinKind, Lock, Select, Write},
};
use proc_macro2::{Span, TokenStream};
use quote::quote;
use std::mem;

mod bulk;
mod expr;
mod source;
use source::{Origin, resolve};

pub(super) struct Compiler<'a> {
    owner: (Option<usize>, &'a syn::Ident),
    first: Option<(&'a Model, syn::Ident)>,
    bindings: Bindings<'a>,
    select: Select,
    ctes: Vec<(String, &'a Model)>,
}

impl<'a> Compiler<'a> {
    fn model(&mut self, name: &syn::Ident) -> syn::Result<(&'a Model, syn::Ident)> {
        self.first
            .take()
            .or_else(|| resolve(self.bindings.models, self.owner, name))
            .ok_or_else(|| syn::Error::new_spanned(name, "unknown database model"))
    }

    pub(super) fn compile(
        models: &'a Models,
        owner: (Option<usize>, &'a syn::Ident),
        dialect: Dialect,
        root: &'a TokenStream,
        fun: &mut syn::ImplItemFn,
        checks: &'a mut TokenStream,
    ) -> syn::Result<Option<backend::Query>> {
        let Some(first) = super::first(&fun.block).and_then(|id| resolve(models, owner, id)) else {
            return Ok(None);
        };
        let sig = &mut fun.sig;
        let params = backend::Parameters::parse(sig, &fun.attrs)?;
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
            owner,
            first: Some(first),
            bindings: Bindings {
                params,
                checks,
                models,
                root,
                dialect,
                fragments: Vec::new(),
            },
            select: Select::default(),
            ctes: Vec::new(),
        };
        let origin = Origin::default();
        let mut with = String::new();
        source::declare(&mut this, locals, origin, &mut with)?;
        let (scope, shape) = this.query(expr, origin)?;
        let selected = match this.select.terminal {
            Some(done) => done,
            None if let Some(kind) = this.select.group.mode => (kind, Span::call_site()),
            None if this.select.is_command() => (Mode::Command, Span::call_site()),
            None => {
                return Err(syn::Error::new_spanned(
                    expr,
                    "query requires a result mode",
                ));
            }
        };
        let (mode, _) = selected;
        let single = matches!(
            mode,
            Mode::One | Mode::First | Mode::Value | Mode::OptionalValue
        ) && this.select.change.is_none()
            && this.select.group.mode.is_none();
        let early = single || matches!(mode, Mode::Cursor) && this.select.change.is_none();
        let mut sql = this.select.sql(&scope, single, dialect, expr, None)?;
        if !with.is_empty() {
            with.extend([" ", &sql]);
            sql = with;
        }
        let row = backend::Query::row(output, selected, dialect, root, owner.1);
        if !matches!(mode, Mode::Command | Mode::Required) {
            let decode = dialect.row();
            let mut desc = quote!(<#row as #decode>::Description);
            if matches!(mode, Mode::Scalar) {
                desc = quote!(::core::option::Option<#desc>);
            }
            this.bindings.checks.extend(quote! {
                let _: *mut #desc = ::core::ptr::null_mut::< <#shape as #decode>::Description >();
            });
        }
        let sql = imported::sql(&sql, &this.bindings);
        Ok(Some(backend::Query {
            params: this.bindings.params,
            sql,
            read_only: early,
            row,
            mode: selected,
        }))
    }

    fn query(
        &mut self,
        expr: &syn::Expr,
        origin: Origin<'_>,
    ) -> syn::Result<(Scope<'a>, TokenStream)> {
        if !self.ctes.is_empty()
            && let Some(name) = crate::ext::expr_ident(expr).map(crate::ext::name)
            && let Some((_, model)) = self.ctes.iter().find(|cte| cte.0 == name)
        {
            let scope = Scope::Model((model, model.name.clone()), origin.base, false);
            self.select.source.table = Some(format!("\"{name}\" AS q{}", origin.base));
            let shape = scope.row(None);
            return Ok((scope, shape));
        }
        let ((scope, mut shape), (name, op), args, types) = match expr {
            syn::Expr::MethodCall(call) if call.attrs.is_empty() => {
                let name = call.method.to_string();
                if name == "update"
                    && let syn::Expr::Call(input) = &*call.receiver
                {
                    let (table, method) = source::operation(input)?;
                    if method.ident == "filter_each" {
                        return bulk::update(self, origin, table, method, input, call);
                    }
                }
                (
                    self.query(&call.receiver, origin)?,
                    (name, &call.method),
                    &call.args,
                    call.turbofish.as_ref(),
                )
            }
            syn::Expr::Call(call) if call.attrs.is_empty() => {
                let (table, method) = source::operation(call)?;
                let name = method.ident.to_string();
                if matches!(name.as_str(), "update" | "delete") {
                    return Err(syn::Error::new_spanned(
                        method,
                        "unsupported initial model operation",
                    ));
                }
                let scope = Scope::Model(self.model(&table.ident)?, origin.base, false);
                let shape = scope.row(None);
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
                ((scope, shape), (name, &method.ident), &call.args, types)
            }
            _ => {
                return Err(syn::Error::new_spanned(
                    expr,
                    "expected a typed query expression",
                ));
            }
        };
        if self.select.terminal.is_some() {
            return Err(syn::Error::new_spanned(expr, "result mode ends the query"));
        }
        let join = match name.as_str() {
            "join" => Some((JoinKind::Inner, "Inner")),
            "left_join" => Some((JoinKind::Left, "Left")),
            "right_join" => Some((JoinKind::Right, "Right")),
            "full_join" => Some((JoinKind::Full, "Full")),
            "lateral_join" => Some((JoinKind::Lateral, "Lateral")),
            "lateral_left_join" => Some((JoinKind::LeftLateral, "LeftLateral")),
            _ => None,
        };
        if types.is_some() && join.is_none() {
            return Err(syn::Error::new_spanned(
                expr,
                "only join names a model type",
            ));
        }
        let set = match (name.as_str(), &self.bindings.dialect) {
            ("union", _) => Some(" UNION "),
            ("union_all", _) => Some(" UNION ALL "),
            ("except", _) => Some(" EXCEPT "),
            ("except_all", Dialect::Postgres) => Some(" EXCEPT ALL "),
            ("intersect_all", Dialect::Postgres) => Some(" INTERSECT ALL "),
            ("intersect", _) => Some(" INTERSECT "),
            _ => None,
        };
        if let Some(op) = set {
            let right = one(args, expr)?;
            let dialect = self.bindings.dialect;
            let mut left = mem::take(&mut self.select);
            let mut fields = mem::take(&mut left.fields);
            if fields.is_empty() && left.change.is_none() {
                scope.columns(&mut fields, true);
            }
            let mut left = left.arm(&scope, dialect, expr, Some(&fields))?;
            let (other, right_ty) = self.query(right, origin)?;
            if self.select.terminal.is_some() {
                return Err(syn::Error::new_spanned(
                    right,
                    "set operands are unfinished reads",
                ));
            }
            let right = mem::take(&mut self.select).arm(&other, dialect, right, None)?;
            self.bindings
                .checks
                .extend(bindings::same(&shape, &right_ty, expr));
            left.reserve(op.len() + right.len());
            left.extend([op, &right]);
            self.select.source.compound = Some(left);
            self.select.fields = fields;
            return Ok((scope, shape));
        }
        let tail = if self.select.source.compound.is_some()
            && !matches!(name.as_str(), "order_by" | "limit" | "offset")
        {
            Some(Mode::named(&name).ok_or_else(|| {
                syn::Error::new_spanned(expr, "use a CTE to query a compound result")
            })?)
        } else {
            None
        };
        if self.select.is_command()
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
        let row =
            |bindings: &mut Bindings| bindings.closure(one(args, expr)?, &[&scope], origin.outer);
        match name.as_str() {
            "distinct" if args.is_empty() => {
                self.select.distinct = Some("DISTINCT".into());
            }
            "distinct_on" if matches!(self.bindings.dialect, Dialect::Postgres) => {
                let (fields, body) = row(&mut self.bindings)?;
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
                let (fields, body) = row(&mut self.bindings)?;
                let (key, ty) = fields.expression(body, &mut self.bindings)?;
                let ty = quote!(#ty);
                if self.select.group.key.replace((key, ty)).is_some() {
                    return Err(syn::Error::new_spanned(expr, "duplicate group_by"));
                }
            }
            "having" if self.select.group.key.is_some() => {
                let (mut fields, body) =
                    self.bindings
                        .closure(one(args, expr)?, &[&scope, &scope], origin.outer)?;
                fields.group = Some(fields.arguments.remove(1).0);
                let cond = expr::predicate(self, origin, body, &fields, None)?;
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
            "filter" => {
                let arg = one(args, expr)?;
                if let syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Bool(value),
                    attrs,
                }) = arg
                    && attrs.is_empty()
                {
                    let filter = self.bindings.filter(op);
                    self.bindings
                        .checks
                        .extend(quote!(let _ = #filter { rows: (), condition: #value };));
                    if !value.value {
                        self.select.predicates.push("FALSE".to_owned());
                    }
                } else {
                    let (fields, body) = self.bindings.scope(arg, &[&scope], origin.outer)?;
                    let mut ty = None;
                    let literal = matches!(body, syn::Expr::Lit(syn::ExprLit {lit:syn::Lit::Bool(value), attrs}) if value.value && attrs.is_empty());
                    let sql = (!literal)
                        .then(|| expr::predicate(self, origin, body, &fields, Some(&mut ty)));
                    self.bindings
                        .references(&fields, body, Some((op, ty.as_ref())))?;
                    if let Some(sql) = sql {
                        self.select.predicates.push(sql?);
                    }
                }
            }
            "select" | "returning" => {
                let (mut fields, body) = row(&mut self.bindings)?;
                if (name == "returning") != self.select.change.is_some() {
                    return Err(syn::Error::new_spanned(
                        expr,
                        "select reads a table; returning reads a write",
                    ));
                }
                fields.qualified =
                    name != "returning" || matches!(self.bindings.dialect, Dialect::Postgres);
                let mut columns = Vec::new();
                shape = expr::project(self, origin, &fields, body, &mut columns)?;
                self.select.fields = columns;
            }
            _ if let Some((kind, variant)) = join => {
                return source::join(
                    self,
                    origin,
                    (scope, shape),
                    (kind, variant, op.span()),
                    types,
                    one(args, expr)?,
                    expr,
                );
            }
            "order_by" | "order_by_desc" => {
                let (fields, body) = row(&mut self.bindings)?;
                let (expr, suffix) = ordering(body, name == "order_by_desc");
                let (mut sql, _) = fields.expression(expr, &mut self.bindings)?;
                if self.select.source.compound.is_some() {
                    sql = imported::ordinal(&self.select.fields, &sql, body, &mut self.bindings)?;
                }
                sql.push_str(suffix);
                self.select.page.ordering.push(sql);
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
                return Ok((scope, quote!(())));
            }
            "insert" | "insert_each" | "update" => {
                let (mut fields, body) = row(&mut self.bindings)?;
                let mut columns = String::new();
                let mut values = (name != "update").then(String::new);
                fields.write_only = values.is_some().then_some(&scope);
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
                if values.is_some() && !matches!(expr, syn::Expr::Call(_)) {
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
                    None => self.select.mutate(
                        format!("UPDATE {table} SET {columns}"),
                        " FROM ",
                        self.bindings.dialect,
                        expr,
                    )?,
                });
                self.select.fields.clear();
                return Ok((scope, quote!(())));
            }
            "delete" if args.is_empty() => {
                self.select.change = Some(self.select.mutate(
                    format!("DELETE FROM {}", scope.source()),
                    " USING ",
                    self.bindings.dialect,
                    expr,
                )?);
                self.select.fields.clear();
                return Ok((scope, quote!(())));
            }
            _ => match tail.or_else(|| Mode::named(&name)) {
                Some(mode) if args.is_empty() && !matches!(mode, Mode::Command) => {
                    self.select.terminal = Some((mode, op.span()));
                }
                _ => return Err(syn::Error::new_spanned(expr, "unsupported query operation")),
            },
        }
        Ok((scope, shape))
    }
}
