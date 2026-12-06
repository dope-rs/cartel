use crate::backend::{self, Mode};
use crate::database::{
    Dialect,
    bindings::Bindings,
    model::{Model, Scope},
    one,
    select::Select,
};
use proc_macro2::TokenStream;
use quote::{quote, quote_spanned};
use std::mem;
use syn::spanned::Spanned;

pub(super) struct Compiler<'a> {
    models: &'a [Model],
    bindings: Bindings,
    select: Select,
}

impl<'a> Compiler<'a> {
    pub(super) fn compile(
        models: &'a [Model],
        owner: &syn::Ident,
        dialect: Dialect,
        root: &syn::Path,
        fun: &mut syn::ImplItemFn,
    ) -> syn::Result<(backend::Query, TokenStream)> {
        let sig = &mut fun.sig;
        let (params, names) = backend::Parameters::parse(sig, &fun.attrs)?;
        let output: syn::Type = match mem::replace(&mut sig.output, syn::ReturnType::Default) {
            syn::ReturnType::Default => syn::parse_quote!(()),
            syn::ReturnType::Type(_, ty) => *ty,
        };
        let [syn::Stmt::Expr(expr, None)] = fun.block.stmts.as_slice() else {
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
            },
            select: Select::default(),
        };
        let (scope, shape, mode) = this.query(expr, owner)?;
        let mode = match mode {
            Some(mode) => mode,
            None if this.select.change.is_some() && !this.select.returning => Mode::Command,
            None => {
                return Err(syn::Error::new_spanned(
                    expr,
                    "query requires a result mode",
                ));
            }
        };
        let sql = this.select.sql(&scope, mode, dialect, expr)?;
        let row = backend::Query::row(output, mode, root, owner);
        let mut checks = this.bindings.checks;
        if !matches!(mode, Mode::Command | Mode::Required) {
            let decode = dialect.row();
            checks.extend(quote_spanned!(expr.span()=>
                fn projection<L: #decode, R: #decode<Description = L::Description>>() {}
                let _ = projection::<#row, #shape>;
            ));
        }
        let query = backend::Query {
            params: this.bindings.params,
            sql: syn::LitStr::new(&sql, sig.ident.span()),
            row,
            mode,
            names,
        };
        Ok((query, quote!(const _: () = { #checks };)))
    }

    fn model(&self, name: &syn::Ident, owner: &syn::Ident, alias: usize) -> syn::Result<Scope<'a>> {
        let name = if name == "Self" { owner } else { name };
        let model = self
            .models
            .iter()
            .find(|model| model.name == *name)
            .ok_or_else(|| syn::Error::new_spanned(name, "unknown database model"))?;
        Ok(Scope::Model(model, alias))
    }

    fn query(
        &mut self,
        expr: &syn::Expr,
        owner: &syn::Ident,
    ) -> syn::Result<(Scope<'a>, TokenStream, Option<Mode>)> {
        let (scope, shape, mode, name, args, types) = match expr {
            syn::Expr::MethodCall(call) if call.attrs.is_empty() => {
                let (scope, shape, mode) = self.query(&call.receiver, owner)?;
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
                let syn::Expr::Path(path) = call.func.as_ref() else {
                    return Err(syn::Error::new_spanned(call, "query starts from a model"));
                };
                let mut parts = path.path.segments.iter();
                let (Some(table), Some(method), None) = (parts.next(), parts.next(), parts.next())
                else {
                    return Err(syn::Error::new_spanned(
                        path,
                        "query starts from Model::operation",
                    ));
                };
                if path.qself.is_some()
                    || !path.attrs.is_empty()
                    || path.path.leading_colon.is_some()
                    || !table.arguments.is_none()
                {
                    return Err(syn::Error::new_spanned(
                        path,
                        "model is declared in this database module",
                    ));
                }
                let name = method.ident.to_string();
                if !matches!(
                    name.as_str(),
                    "filter" | "select" | "join" | "all" | "insert"
                ) {
                    return Err(syn::Error::new_spanned(
                        method,
                        "unsupported initial model operation",
                    ));
                }
                let scope = self.model(&table.ident, owner, 0)?;
                let shape = scope.columns(&mut self.select.fields);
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
        if types.is_some() && name != "join" {
            return Err(syn::Error::new_spanned(
                expr,
                "only join names a model type",
            ));
        }
        let command = self.select.change.is_some() && !self.select.returning;
        if command != matches!(name.as_str(), "returning" | "required") {
            return Err(syn::Error::new_spanned(
                expr,
                "only a write may be followed by returning or required",
            ));
        }
        match name.as_str() {
            "filter" => {
                let (fields, body) = self.bindings.closure(one(args, expr)?, &scope, None)?;
                let sql = self.bindings.predicate(body, &fields)?;
                self.select.predicates.push(sql);
                Ok((scope, shape, None))
            }
            "select" | "returning" => {
                let (fields, body) = self.bindings.closure(one(args, expr)?, &scope, None)?;
                if (name == "returning") != self.select.change.is_some() {
                    return Err(syn::Error::new_spanned(
                        expr,
                        "select reads a table; returning reads a write",
                    ));
                }
                self.select.fields.clear();
                let shape = fields.project(body, &mut self.select.fields)?;
                self.select.returning = name == "returning";
                Ok((scope, shape, None))
            }
            "join" => {
                let Some(types) = types else {
                    return Err(syn::Error::new_spanned(expr, "join names its model type"));
                };
                let syn::GenericArgument::Type(syn::Type::Path(path)) = one(&types.args, expr)?
                else {
                    return Err(syn::Error::new_spanned(types, "join names one model type"));
                };
                let Some(joined) = path
                    .path
                    .get_ident()
                    .filter(|_| path.qself.is_none() && path.attrs.is_empty())
                else {
                    return Err(syn::Error::new_spanned(path, "join names a declared model"));
                };
                let right = self.model(joined, owner, self.select.joins.len() + 1)?;
                let (fields, body) =
                    self.bindings
                        .closure(one(args, expr)?, &scope, Some(&right))?;
                let before = self.bindings.params.captures.len();
                let on = self.bindings.predicate(body, &fields)?;
                if self.bindings.params.captures.len() != before {
                    return Err(syn::Error::new_spanned(
                        body,
                        "join relates model fields; filter binds parameters",
                    ));
                }
                self.select
                    .joins
                    .push(format!("INNER JOIN {} ON {on}", right.source()));
                let joined = right.columns(&mut self.select.fields);
                Ok((
                    Scope::Pair(Box::new([scope, right])),
                    quote!((#shape, #joined)),
                    None,
                ))
            }
            "order_by" => {
                let (fields, body) = self.bindings.closure(one(args, expr)?, &scope, None)?;
                let syn::Expr::MethodCall(call) = body else {
                    return Err(syn::Error::new_spanned(
                        body,
                        "order uses field.asc() or field.desc()",
                    ));
                };
                if !call.attrs.is_empty()
                    || call.turbofish.is_some()
                    || !call.args.is_empty()
                    || (call.method != "asc" && call.method != "desc")
                {
                    return Err(syn::Error::new_spanned(
                        call,
                        "order uses field.asc() or field.desc()",
                    ));
                }
                let (field, _) = fields.column(&call.receiver)?;
                self.select.ordering.push(format!(
                    "{field} {}",
                    call.method.to_string().to_uppercase()
                ));
                Ok((scope, shape, None))
            }
            "limit" | "offset" => {
                let sql = self.bindings.count(one(args, expr)?)?;
                let bound = if name == "limit" {
                    &mut self.select.limit
                } else {
                    &mut self.select.offset
                };
                if bound.replace(sql).is_some() {
                    return Err(syn::Error::new_spanned(expr, "duplicate query bound"));
                }
                Ok((scope, shape, None))
            }
            "insert" | "update" => {
                let (fields, body) = self.bindings.closure(one(args, expr)?, &scope, None)?;
                let mut writes = Vec::new();
                self.bindings.writes(body, &fields, &mut writes)?;
                if (name == "insert" && !matches!(expr, syn::Expr::Call(_)))
                    || self.select.change.is_some()
                    || !self.select.joins.is_empty()
                {
                    return Err(syn::Error::new_spanned(expr, "write targets one model"));
                }
                self.select.change = Some(if name == "update" {
                    format!(
                        "UPDATE {} SET {}",
                        scope.source(),
                        writes
                            .iter()
                            .map(|(column, value)| format!("{column} = {value}"))
                            .collect::<Vec<_>>()
                            .join(",")
                    )
                } else {
                    let columns = writes
                        .iter()
                        .map(|(column, _)| column.as_str())
                        .collect::<Vec<_>>()
                        .join(",");
                    let values = writes
                        .iter()
                        .map(|(_, value)| value.as_str())
                        .collect::<Vec<_>>()
                        .join(",");
                    format!(
                        "INSERT INTO {} ({columns}) VALUES ({values})",
                        scope.source()
                    )
                });
                self.select.fields.clear();
                Ok((scope, quote!(()), None))
            }
            "delete" if args.is_empty() => {
                self.select.change = Some(format!("DELETE FROM {}", scope.source()));
                self.select.fields.clear();
                Ok((scope, quote!(()), None))
            }
            _ => match Mode::named(&name) {
                Some(mode) if args.is_empty() && !matches!(mode, Mode::Command | Mode::Scalar) => {
                    Ok((scope, shape, Some(mode)))
                }
                _ => Err(syn::Error::new_spanned(expr, "unsupported query operation")),
            },
        }
    }
}
