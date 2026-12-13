use crate::database::{
    Argument, Dialect,
    bindings::{Bindings, same, ungroup},
    model::{self, Model, Scope},
    one, reject,
    scalar::{self, array, builtin, literal},
    sql::Sql,
};
use crate::ext;
use proc_macro2::TokenStream;
use quote::quote;
use std::{borrow::Cow, ptr};

pub(super) enum Column<'a> {
    Local(&'a str, &'a syn::Type),
    Import(&'a Model, syn::Ident),
}

impl Column<'_> {
    pub(super) fn name(&self, alias: Option<usize>) -> Sql {
        match self {
            Self::Local(name, _) => model::column(alias, name),
            Self::Import(model, field) => Sql::column(&model.name, alias, Some(field)),
        }
    }

    pub(super) fn ty(&self) -> Cow<'_, syn::Type> {
        match self {
            Self::Local(_, ty) => Cow::Borrowed(ty),
            Self::Import(model, field) => {
                let name = &model.name;
                Cow::Owned(
                    syn::parse_quote!(<#name as ::cartel_pg::sql::Column<{ #name::#field().0 }>>::Value),
                )
            }
        }
    }
}

pub(super) struct Fields<'a> {
    pub(super) arguments: Vec<Argument<'a>>,
    pub(super) qualified: bool,
    pub(super) group: Option<Cow<'a, str>>,
    pub(super) write_only: Option<&'a Scope<'a>>,
}

fn base(field: &syn::ExprField) -> syn::Result<&syn::Expr> {
    field
        .attrs
        .is_empty()
        .then_some(field.base.as_ref())
        .ok_or_else(|| syn::Error::new_spanned(field, "expected a plain model field"))
}

impl<'a> Fields<'a> {
    fn argument(&self, id: &syn::Ident) -> Option<&'a Scope<'a>> {
        let key = ext::name(id);
        self.arguments
            .iter()
            .find_map(|arg| (arg.0 == key).then_some(arg.2))
    }

    pub(super) fn scope(&self, expr: &syn::Expr) -> syn::Result<&'a Scope<'a>> {
        match expr {
            syn::Expr::Path(..) if let Some(id) = ext::expr_ident(expr) => self
                .argument(id)
                .ok_or_else(|| syn::Error::new_spanned(id, "unknown model argument")),
            syn::Expr::Field(field) if field.attrs.is_empty() => {
                let part = match (self.scope(&field.base)?, &field.member) {
                    (Scope::Pair(pair), syn::Member::Unnamed(i)) => pair.get(i.index as usize),
                    _ => None,
                };
                part.ok_or_else(|| {
                    syn::Error::new_spanned(field, "expected a joined model component")
                })
            }
            _ => reject(expr, "expected a model argument"),
        }
    }

    pub(super) fn value(&self, expr: &syn::Expr) -> Option<(Sql, &'a syn::Type)> {
        let Scope::Value(slot, ty) = self.argument(ext::expr_ident(expr)?)? else {
            return None;
        };
        Some((format!("input.f{slot}").into(), *ty))
    }

    pub(super) fn field(&self, expr: &syn::Expr) -> syn::Result<Column<'a>> {
        let syn::Expr::Field(field) = expr else {
            return reject(expr, "expected a model field");
        };
        let scope = self.scope(base(field)?)?;
        let mut target = self.arguments[0].2;
        while let Scope::Pair(pair) = target {
            target = &pair[0];
        }
        if !ptr::eq(scope, target) {
            return reject(field, "expected a target model field");
        }
        Ok(scope.column(field)?.1)
    }

    pub(super) fn expression(
        &self,
        expr: &syn::Expr,
        bindings: &mut Bindings,
    ) -> syn::Result<(Sql, syn::Type)> {
        let expr = ungroup(expr);
        match expr {
            syn::Expr::Field(field) => self.column_type(expr, field, bindings, false),
            syn::Expr::Binary(binary) if binary.attrs.is_empty() => {
                scalar::arithmetic(binary, self, bindings, None)
            }
            syn::Expr::Lit(_) | syn::Expr::Unary(_) => literal::lower(expr, bindings, None),
            syn::Expr::Index(index)
                if index.attrs.is_empty() && matches!(bindings.dialect, Dialect::Postgres) =>
            {
                array::subscript(self, index, bindings)
            }
            _ if matches!(bindings.dialect, Dialect::Postgres)
                && let Some(array) = array::syntax(expr) =>
            {
                array::construct(self, array, bindings)
            }
            syn::Expr::Path(_) if let Some((sql, ty)) = self.value(expr) => Ok((sql, ty.clone())),
            syn::Expr::Reference(_) | syn::Expr::Path(_) => bindings
                .capture::<false>(expr)
                .map(|(ty, sql)| (sql, ty.clone()))
                .map_err(|error| scalar::rejected(self, bindings, expr, error)),
            _ => builtin::native(self, expr, bindings)?.ok_or_else(|| {
                scalar::rejected(
                    self,
                    bindings,
                    expr,
                    syn::Error::new_spanned(expr, "unsupported SQL expression"),
                )
            }),
        }
    }

    pub(super) fn operand(
        &self,
        expr: &syn::Expr,
        bindings: &mut Bindings,
    ) -> syn::Result<(Sql, syn::Type)> {
        let expr = ungroup(expr);
        let (Dialect::Postgres, syn::Expr::Field(field)) = (bindings.dialect, expr) else {
            return self.expression(expr, bindings);
        };
        self.column_type(expr, field, bindings, true)
    }

    pub(super) fn column_type(
        &self,
        expr: &syn::Expr,
        field: &syn::ExprField,
        bindings: &mut Bindings,
        describe: bool,
    ) -> syn::Result<(Sql, syn::Type)> {
        let scope = self
            .scope(base(field)?)
            .map_err(|error| scalar::rejected(self, bindings, expr, error))?;
        if self.write_only.is_some_and(|target| ptr::eq(scope, target)) {
            return reject(field, "insert values read only source fields");
        }
        let (alias, column) = scope.column(field)?;
        let declared = column.ty();
        let ty = match (scope, bindings.dialect) {
            (Scope::Model(_, _, true), Dialect::Postgres) => syn::parse_quote!(
                ::core::option::Option<<<#declared as ::cartel_pg::schema::Row>::Description as ::cartel_pg::expr::input::Input>::Base>
            ),
            (Scope::Model(_, _, true), Dialect::Sqlite) if some_type(&declared).is_none() => {
                syn::parse_quote!(::core::option::Option<#declared>)
            }
            _ if describe => {
                syn::parse_quote!(<#declared as ::cartel_pg::schema::Row>::Description)
            }
            _ => declared.into_owned(),
        };
        Ok((column.name(self.qualified.then_some(alias)), ty))
    }

    pub(super) fn window(
        &self,
        call: &syn::ExprMethodCall,
        bindings: &mut Bindings,
    ) -> syn::Result<(Sql, TokenStream)> {
        let syn::Expr::Call(fun) = &*call.receiver else {
            return reject(call, "expected a window function");
        };
        let name = function(&fun.func)
            .ok_or_else(|| syn::Error::new_spanned(&fun.func, "expected a window function"))?;
        let method = crate::ext::name(&name.ident);
        let (sql, ty) = match method.as_str() {
            "row_number" | "rank" | "dense_rank"
                if fun.args.is_empty() && name.arguments.is_none() =>
            {
                (Sql::from(method.to_ascii_uppercase()) + "()", quote!(i64))
            }
            "lag" | "lead" if fun.args.len() == 2 => {
                let (field, ty) = self.expression(&fun.args[0], bindings)?;
                let offset = bindings.count(&fun.args[1], true)?;
                if let syn::PathArguments::AngleBracketed(types) = &name.arguments {
                    let args = &types.args;
                    if args.len() != 2
                        || !matches!(&args[0], syn::GenericArgument::Type(syn::Type::Infer(_)))
                    {
                        return reject(types, "lag and lead infer the input type");
                    }
                    let syn::GenericArgument::Type(out) = &args[1] else {
                        return reject(types, "expected a result type");
                    };
                    bindings.checks.extend(same(&ty, out, &fun.args[0]));
                } else if !name.arguments.is_none() {
                    return reject(name, "unexpected window arguments");
                }
                let cell = scalar::basis(&ty, bindings.dialect);
                (
                    Sql::from(method.to_ascii_uppercase()) + "(" + field + "," + offset + ")",
                    quote!(::core::option::Option<#cell>),
                )
            }
            "count" if name.arguments.is_none() && fun.args.is_empty() => {
                ("COUNT(*)".into(), quote!(i64))
            }
            "count" | "sum" | "avg" | "min" | "max" if name.arguments.is_none() => {
                self.aggregate(&method, one(&fun.args, fun)?, bindings)?
            }
            _ => return reject(fun, "unsupported window function"),
        };
        let syn::Expr::Closure(window) = one(&call.args, call)? else {
            return reject(call, "expected a window declaration");
        };
        let syn::Pat::Ident(arg) = one(&window.inputs, window)? else {
            return reject(window, "expected a window argument");
        };
        let mut body = &*window.body;
        let mut clauses = Vec::new();
        while let syn::Expr::MethodCall(clause) = body {
            if !clause.attrs.is_empty() || clause.turbofish.is_some() {
                return reject(clause, "expected a window clause");
            }
            clauses.push(clause);
            body = &clause.receiver;
        }
        if !ext::is_plain(arg)
            || !ext::expr_ident(body).is_some_and(|id| ext::name(id) == ext::name(&arg.ident))
        {
            return reject(body, "unknown window argument");
        }
        let (mut parts, mut order) = (Sql::default(), Sql::default());
        for clause in clauses.into_iter().rev() {
            let expr = one(&clause.args, clause)?;
            let (target, prefix, (expr, suffix)) = match clause.method.to_string().as_str() {
                "partition_by" => (&mut parts, "PARTITION BY ", (expr, "")),
                name @ ("order_by" | "order_by_desc") => (
                    &mut order,
                    "ORDER BY ",
                    ordering(expr, name == "order_by_desc"),
                ),
                _ => {
                    return Err(syn::Error::new(
                        clause.method.span(),
                        "unknown window clause",
                    ));
                }
            };
            let (sql, _) = self.expression(expr, bindings)?;
            *target += if target.is_empty() { prefix } else { "," };
            *target += sql;
            *target += suffix;
        }
        if !parts.is_empty() && !order.is_empty() {
            parts += " ";
        }
        Ok((sql + " OVER (" + parts + order + ")", ty))
    }

    pub(super) fn aggregate(
        &self,
        name: &str,
        expr: &syn::Expr,
        bindings: &mut Bindings,
    ) -> syn::Result<(Sql, TokenStream)> {
        if name == "count" {
            let (sql, _) = self.expression(expr, bindings)?;
            return Ok((Sql::from("COUNT(") + sql + ")", quote!(i64)));
        }
        let (sql, operand) = self.operand(expr, bindings)?;
        let operand = scalar::basis(&operand, bindings.dialect);
        let ty = match (name, bindings.dialect) {
            ("min" | "max", Dialect::Postgres) => {
                bindings.checks.extend(quote!({
                    fn admits<T: ::cartel_pg::expr::builtin::MinMax + ?Sized>() {}
                    let _ = admits::<#operand>;
                }));
                quote!(<#operand as ::cartel_pg::expr::builtin::Value>::Owned)
            }
            ("min" | "max", Dialect::Sqlite) => quote!(#operand),
            ("sum", Dialect::Postgres) => {
                quote!(<#operand as ::cartel_pg::expr::input::Sum>::Output)
            }
            ("avg", Dialect::Postgres) => {
                bindings.checks.extend(quote!({
                    fn admits<T: ::cartel_pg::expr::input::Mean>() {}
                    let _ = admits::<#operand>;
                }));
                quote!(f64)
            }
            ("sum" | "avg", Dialect::Sqlite) => {
                let syn::Type::Path(path) = &operand else {
                    return reject(operand, "numeric aggregate requires a numeric field");
                };
                let id = path.path.segments.last().map(|seg| &seg.ident);
                let input = id.map(ToString::to_string);
                let result = match (name, input.as_deref()) {
                    ("sum", Some("i32" | "i64")) => quote!(i64),
                    ("avg", Some("i32" | "i64")) | (_, Some("f64")) => quote!(f64),
                    _ => return reject(operand, "unsupported aggregate result for this dialect"),
                };
                bindings
                    .checks
                    .extend(same(&quote!(::core::primitive::#id), &operand, expr));
                result
            }
            _ => return reject(expr, "unknown aggregate"),
        };
        Ok((
            Sql::from(name.to_ascii_uppercase()) + "(" + sql + ")",
            quote!(::core::option::Option<#ty>),
        ))
    }
}

pub(super) fn ordering(expr: &syn::Expr, desc: bool) -> (&syn::Expr, &str) {
    if desc {
        return (expr, " DESC");
    }
    if let syn::Expr::MethodCall(call) = expr
        && call.attrs.is_empty()
        && call.turbofish.is_none()
        && call.args.is_empty()
    {
        match call.method.to_string().as_str() {
            "asc" => return (&call.receiver, " ASC"),
            "desc" => return (&call.receiver, " DESC"),
            _ => {}
        }
    }
    (expr, "")
}

pub(super) fn function(expr: &syn::Expr) -> Option<&syn::PathSegment> {
    let syn::Expr::Path(path) = expr else {
        return None;
    };
    let parts = &path.path.segments;
    let head = parts.get(0)?;
    match (path.qself.as_ref(), parts.len()) {
        (None, 1) => Some(head),
        (None, 2) if head.ident == "Dialect" && head.arguments.is_none() => parts.get(1),
        _ => None,
    }
}

pub(super) fn some_type(ty: &syn::Type) -> Option<&syn::Type> {
    match ty {
        syn::Type::Path(path) if path.qself.is_none() => {
            ext::type_arg::<true>(&path.path, "Option")
        }
        _ => None,
    }
}
