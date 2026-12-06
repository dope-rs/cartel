use crate::database::{
    Argument, Dialect,
    bindings::{Bindings, same, ungroup},
    model::{self, Scope},
    scalar::{self, array, literal},
};
use proc_macro2::TokenStream;
use quote::quote;
use std::ptr;
use syn::punctuated::Punctuated;

pub(super) struct Fields<'a> {
    pub(super) arguments: Vec<Argument<'a>>,
    pub(super) qualified: bool,
    pub(super) group: Option<syn::Ident>,
}

impl<'a> Fields<'a> {
    pub(super) fn scope(&self, expr: &syn::Expr) -> syn::Result<&'a Scope<'a>> {
        match expr {
            syn::Expr::Path(..) => {
                let Some(name) = crate::ext::expr_ident(expr) else {
                    return Err(syn::Error::new_spanned(expr, "expected a model argument"));
                };
                self.arguments
                    .iter()
                    .find_map(|(arg, scope)| (arg == name).then_some(*scope))
                    .ok_or_else(|| syn::Error::new_spanned(name, "unknown model argument"))
            }
            syn::Expr::Field(field) if field.attrs.is_empty() => {
                let scope = self.scope(&field.base)?;
                if let (syn::Member::Unnamed(index), Scope::Pair(pair)) = (&field.member, scope)
                    && let Some(part) = pair.get(index.index as usize)
                {
                    Ok(part)
                } else {
                    Err(syn::Error::new_spanned(
                        field,
                        "expected a joined model component",
                    ))
                }
            }
            _ => Err(syn::Error::new_spanned(expr, "expected a model argument")),
        }
    }

    pub(super) fn value(&self, expr: &syn::Expr) -> Option<(String, &'a syn::Type)> {
        let id = crate::ext::expr_ident(expr)?;
        self.arguments.iter().find_map(|(arg, scope)| match scope {
            Scope::Value(slot, ty) if arg == id => Some((format!("input.f{slot}"), *ty)),
            _ => None,
        })
    }

    pub(super) fn target(&self, expr: &syn::Expr) -> syn::Result<bool> {
        match ungroup(expr) {
            syn::Expr::Field(field) => Ok(ptr::eq(self.scope(&field.base)?, self.arguments[0].1)),
            syn::Expr::Binary(op) => Ok(self.target(&op.left)? || self.target(&op.right)?),
            syn::Expr::Unary(op) => self.target(&op.expr),
            syn::Expr::Reference(borrow) => self.target(&borrow.expr),
            syn::Expr::Index(index) => Ok(self.target(&index.expr)? || self.target(&index.index)?),
            syn::Expr::Array(array) => self.targets(&array.elems),
            syn::Expr::MethodCall(call) if self.target(&call.receiver)? => Ok(true),
            syn::Expr::MethodCall(call) => self.targets(&call.args),
            syn::Expr::Call(call) => self.targets(&call.args),
            _ => Ok(false),
        }
    }

    fn targets(&self, args: &Punctuated<syn::Expr, syn::Token![,]>) -> syn::Result<bool> {
        for arg in args {
            if self.target(arg)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn field(&self, expr: &syn::Expr) -> syn::Result<(usize, &'a str, &'a syn::Type)> {
        let syn::Expr::Field(field) = expr else {
            return Err(syn::Error::new_spanned(expr, "expected a model field"));
        };
        if !field.attrs.is_empty() {
            return Err(syn::Error::new_spanned(
                field,
                "expected a plain model field",
            ));
        }
        self.scope(&field.base)?.column(field)
    }

    pub(super) fn expression(
        &self,
        expr: &syn::Expr,
        bindings: &mut Bindings,
    ) -> syn::Result<(String, syn::Type)> {
        let expr = ungroup(expr);
        match expr {
            syn::Expr::Field(field) => self.column_type(field, bindings, false),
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
                .capture(expr)
                .map_err(|error| scalar::rejected(self, bindings, expr, error)),
            _ => scalar::native(self, expr, bindings)?.ok_or_else(|| {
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
    ) -> syn::Result<(String, syn::Type)> {
        match (bindings.dialect, ungroup(expr)) {
            (Dialect::Postgres, syn::Expr::Field(field)) => self.column_type(field, bindings, true),
            _ => self.expression(expr, bindings),
        }
    }

    pub(super) fn column_type(
        &self,
        field: &syn::ExprField,
        bindings: &mut Bindings,
        describe: bool,
    ) -> syn::Result<(String, syn::Type)> {
        if !field.attrs.is_empty() {
            return Err(syn::Error::new_spanned(
                field,
                "expected a plain model field",
            ));
        }
        let scope = self.scope(&field.base).map_err(|error| {
            scalar::rejected(self, bindings, &syn::Expr::Field(field.clone()), error)
        })?;
        let (alias, name, declared) = scope.column(field)?;
        let ty = if describe {
            syn::parse_quote!(<#declared as ::cartel_pg::schema::Row>::Description)
        } else {
            declared.clone()
        };
        let ty = match (scope, bindings.dialect) {
            (Scope::Model(_, _, true), Dialect::Postgres) => syn::parse_quote!(
                ::core::option::Option<<<#declared as ::cartel_pg::schema::Row>::Description as ::cartel_pg::expr::input::Input>::Base>
            ),
            (Scope::Model(_, _, true), Dialect::Sqlite) if some_type(&ty).is_none() => {
                syn::parse_quote!(::core::option::Option<#ty>)
            }
            _ => ty,
        };
        Ok((model::column(alias, name, self.qualified), ty))
    }

    pub(super) fn window(
        &self,
        call: &syn::ExprMethodCall,
        bindings: &mut Bindings,
    ) -> syn::Result<(String, TokenStream)> {
        use crate::database::one;
        let syn::Expr::Call(fun) = &*call.receiver else {
            return Err(syn::Error::new_spanned(call, "expected a window function"));
        };
        let syn::Expr::Path(path) = &*fun.func else {
            return Err(syn::Error::new_spanned(
                fun,
                "expected Dialect window function",
            ));
        };
        let name = function(path)
            .ok_or_else(|| syn::Error::new_spanned(path, "expected a window function"))?;
        let method = crate::ext::name(&name.ident);
        let symbol = method.to_ascii_uppercase();
        let (sql, ty) = match method.as_str() {
            "row_number" | "rank" | "dense_rank"
                if fun.args.is_empty() && name.arguments.is_none() =>
            {
                (format!("{symbol}()"), quote!(i64))
            }
            "lag" | "lead" if fun.args.len() == 2 => {
                let (field, ty) = self.expression(&fun.args[0], bindings)?;
                let offset = bindings.count(&fun.args[1], true)?;
                if let syn::PathArguments::AngleBracketed(types) = &name.arguments {
                    if types.args.len() != 2
                        || !matches!(
                            &types.args[0],
                            syn::GenericArgument::Type(syn::Type::Infer(_))
                        )
                    {
                        return Err(syn::Error::new_spanned(
                            types,
                            "lag and lead infer the input type",
                        ));
                    }
                    let syn::GenericArgument::Type(out) = &types.args[1] else {
                        return Err(syn::Error::new_spanned(types, "expected a result type"));
                    };
                    bindings.checks.extend(same(&ty, out, &fun.args[0]));
                } else if !name.arguments.is_none() {
                    return Err(syn::Error::new_spanned(name, "unexpected window arguments"));
                }
                let cell = scalar::basis(&ty, bindings.dialect);
                (
                    format!("{symbol}({field},{offset})"),
                    quote!(::core::option::Option<#cell>),
                )
            }
            "count" if name.arguments.is_none() => {
                let field = self.expression(one(&fun.args, fun)?, bindings)?.0;
                (format!("COUNT({field})"), quote!(i64))
            }
            "sum" | "avg" | "min" | "max" if name.arguments.is_none() => {
                self.aggregate(&method, one(&fun.args, fun)?, bindings)?
            }
            _ => return Err(syn::Error::new_spanned(fun, "unsupported window function")),
        };
        let syn::Expr::Closure(window) = one(&call.args, call)? else {
            return Err(syn::Error::new_spanned(
                call,
                "expected a window declaration",
            ));
        };
        let syn::Pat::Ident(arg) = one(&window.inputs, window)? else {
            return Err(syn::Error::new_spanned(
                window,
                "expected a window argument",
            ));
        };
        let mut body = &*window.body;
        let mut clauses = Vec::new();
        while let syn::Expr::MethodCall(clause) = body {
            if !clause.attrs.is_empty() || clause.turbofish.is_some() {
                return Err(syn::Error::new_spanned(clause, "expected a window clause"));
            }
            clauses.push(clause);
            body = &clause.receiver;
        }
        if !crate::ext::is_plain(arg) || crate::ext::expr_ident(body) != Some(&arg.ident) {
            return Err(syn::Error::new_spanned(body, "unknown window argument"));
        }
        let (mut parts, mut order) = (Vec::new(), Vec::new());
        for clause in clauses.into_iter().rev() {
            let expr = one(&clause.args, clause)?;
            if clause.method == "order_by" {
                order.push(self.order(expr, bindings)?);
            } else if clause.method == "partition_by" {
                parts.push(self.expression(expr, bindings)?.0);
            } else {
                return Err(syn::Error::new_spanned(
                    &clause.method,
                    "unknown window clause",
                ));
            }
        }
        let clauses = [("PARTITION BY", parts), ("ORDER BY", order)]
            .into_iter()
            .filter(|clause| !clause.1.is_empty())
            .map(|(kind, items)| format!("{kind} {}", items.join(",")))
            .collect::<Vec<_>>()
            .join(" ");
        Ok((format!("{sql} OVER ({clauses})"), ty))
    }

    pub(super) fn order(&self, expr: &syn::Expr, bindings: &mut Bindings) -> syn::Result<String> {
        if let syn::Expr::MethodCall(call) = expr
            && call.attrs.is_empty()
            && call.turbofish.is_none()
            && call.args.is_empty()
            && (call.method == "asc" || call.method == "desc")
        {
            let (sql, _) = self.expression(&call.receiver, bindings)?;
            return Ok(format!(
                "{sql} {}",
                call.method.to_string().to_ascii_uppercase()
            ));
        }
        Ok(self.expression(expr, bindings)?.0)
    }

    pub(super) fn aggregate(
        &self,
        name: &str,
        expr: &syn::Expr,
        bindings: &mut Bindings,
    ) -> syn::Result<(String, TokenStream)> {
        use crate::database::Dialect;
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
                    return Err(syn::Error::new_spanned(
                        operand,
                        "numeric aggregate requires a numeric field",
                    ));
                };
                let id = path.path.segments.last().map(|seg| &seg.ident);
                let input = id.map(ToString::to_string);
                let result = match (name, input.as_deref()) {
                    ("sum", Some("i32" | "i64")) => quote!(i64),
                    ("avg", Some("i32" | "i64")) | (_, Some("f64")) => quote!(f64),
                    _ => {
                        return Err(syn::Error::new_spanned(
                            operand,
                            "unsupported aggregate result for this dialect",
                        ));
                    }
                };
                bindings
                    .checks
                    .extend(same(&quote!(::core::primitive::#id), &operand, expr));
                result
            }
            _ => return Err(syn::Error::new_spanned(expr, "unknown aggregate")),
        };
        Ok((
            format!("{}({sql})", name.to_ascii_uppercase()),
            quote!(::core::option::Option<#ty>),
        ))
    }
}

pub(super) fn function(path: &syn::ExprPath) -> Option<&syn::PathSegment> {
    let parts = &path.path.segments;
    let head = parts.get(0)?;
    match (path.qself.as_ref(), parts.len()) {
        (None, 1) => Some(head),
        (None, 2) if head.ident == "Dialect" && head.arguments.is_none() => parts.get(1),
        _ => None,
    }
}

pub(super) fn some_type(ty: &syn::Type) -> Option<&syn::Type> {
    let syn::Type::Path(path) = ty else {
        return None;
    };
    let segment = path.path.segments.last()?;
    let syn::PathArguments::AngleBracketed(args) = &segment.arguments else {
        return None;
    };
    if path.qself.is_none()
        && segment.ident == "Option"
        && args.args.len() == 1
        && let syn::GenericArgument::Type(inner) = args.args.first()?
    {
        Some(inner)
    } else {
        None
    }
}
