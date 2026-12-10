use crate::database::{
    Dialect,
    bindings::{same, ungroup},
    compiler::{
        Compiler,
        source::{self, Origin},
    },
    fields::Fields,
    one,
    scalar::{self, builtin},
};
use proc_macro2::TokenStream;
use quote::quote;

pub(super) fn project(
    ctx: &mut Compiler<'_>,
    origin: Origin<'_>,
    fields: &Fields<'_>,
    expr: &syn::Expr,
    columns: &mut Vec<String>,
) -> syn::Result<TokenStream> {
    let expr = ungroup(expr);
    match expr {
        syn::Expr::MethodCall(call) => {
            let name = call.method.to_string();
            if name == "over" && call.attrs.is_empty() && call.turbofish.is_none() {
                let (sql, ty) = fields.window(call, &mut ctx.bindings)?;
                columns.push(sql);
                return Ok(ty);
            }
            if matches!(
                crate::ext::unraw(&name),
                "count" | "sum" | "avg" | "min" | "max"
            ) {
                let (select, scope, shape) = source::nested(ctx, origin, fields, expr)?;
                if select.terminal.is_some()
                    || select.group.key.is_some()
                    || select.group.mode.is_none()
                    || select.page.limit.is_some()
                    || select.page.offset.is_some()
                    || select.source.compound.is_some()
                {
                    return Err(syn::Error::new_spanned(
                        expr,
                        "scalar aggregate requires a single result row",
                    ));
                }
                let sql = select.sql(&scope, false, ctx.bindings.dialect, expr, None)?;
                columns.push(format!("({sql})"));
                return Ok(shape);
            }
        }
        syn::Expr::Tuple(tuple) if tuple.attrs.is_empty() => {
            if !(2..=4).contains(&tuple.elems.len()) {
                return Err(syn::Error::new_spanned(
                    tuple,
                    "project two to four tuple elements",
                ));
            }
            let types = tuple
                .elems
                .iter()
                .map(|item| project(ctx, origin, fields, item, columns))
                .collect::<syn::Result<Vec<_>>>()?;
            return Ok(quote!((#(#types,)*)));
        }
        syn::Expr::Path(_)
        | syn::Expr::Field(syn::ExprField {
            member: syn::Member::Unnamed(_),
            ..
        }) if let Ok(scope) = fields.scope(expr) => {
            scope.columns(columns, fields.qualified);
            return Ok(scope.row(None));
        }
        _ => {}
    }
    let (sql, ty) = fields.expression(expr, &mut ctx.bindings)?;
    columns.push(sql);
    Ok(quote!(#ty))
}

pub(super) fn predicate(
    ctx: &mut Compiler<'_>,
    origin: Origin<'_>,
    expr: &syn::Expr,
    fields: &Fields<'_>,
    cond: Option<&mut Option<syn::Type>>,
) -> syn::Result<String> {
    let expr = ungroup(expr);
    if let syn::Expr::Call(call) = expr
        && call.attrs.is_empty()
        && let Some(op) =
            crate::ext::expr_ident(&call.func).and_then(|id| match id.to_string().as_str() {
                "exists" => Some("EXISTS"),
                "not_exists" => Some("NOT EXISTS"),
                _ => None,
            })
    {
        let arg = one(&call.args, call)?;
        let (select, scope, _) = source::nested(ctx, origin, fields, arg)?;
        if select.terminal.is_some() {
            return Err(syn::Error::new_spanned(arg, "exists takes a read query"));
        }
        let sql = select.sql(&scope, false, ctx.bindings.dialect, arg, None)?;
        return Ok(format!("{op} ({sql})"));
    }
    let value = match expr {
        syn::Expr::Field(_) => Some(fields.operand(expr, &mut ctx.bindings)?),
        _ => builtin::native(fields, expr, &mut ctx.bindings)?,
    };
    if let Some((sql, ty)) = value {
        let base = scalar::basis(&ty, ctx.bindings.dialect);
        if let Some(cond) = cond {
            *cond = Some(base);
        } else {
            ctx.bindings.checks.extend(same(&quote!(bool), &base, expr));
        }
        return Ok(sql);
    }
    let (left, op, right) = match expr {
        syn::Expr::Binary(binary) if binary.attrs.is_empty() => {
            let op = match binary.op {
                syn::BinOp::Eq(_) => "=",
                syn::BinOp::Ne(_) => "<>",
                syn::BinOp::Lt(_) => "<",
                syn::BinOp::Le(_) => "<=",
                syn::BinOp::Gt(_) => ">",
                syn::BinOp::Ge(_) => ">=",
                syn::BinOp::And(_) => "AND",
                syn::BinOp::Or(_) => "OR",
                _ => return Err(syn::Error::new_spanned(binary.op, "expected a comparison")),
            };
            (&*binary.left, op, Some(&*binary.right))
        }
        syn::Expr::Unary(unary)
            if unary.attrs.is_empty() && matches!(unary.op, syn::UnOp::Not(_)) =>
        {
            (&*unary.expr, "NOT", None)
        }
        syn::Expr::MethodCall(call) if call.attrs.is_empty() && call.turbofish.is_none() => {
            let op = match call.method.to_string().as_str() {
                "like" => "LIKE",
                "glob" if matches!(ctx.bindings.dialect, Dialect::Sqlite) => "GLOB",
                spelling @ ("in_" | "not_in")
                    if matches!(ctx.bindings.dialect, Dialect::Postgres) =>
                {
                    let (sql, ty) = fields.operand(&call.receiver, &mut ctx.bindings)?;
                    let ty = scalar::base(&ty);
                    let slot = ctx.bindings.array(&ty, one(&call.args, call)?)?;
                    let op = if spelling == "in_" { "= ANY" } else { "<> ALL" };
                    return Ok(format!("{sql} {op}({slot})"));
                }
                "eq" => "=",
                "ne" => "<>",
                "lt" => "<",
                "le" => "<=",
                "gt" => ">",
                "ge" => ">=",
                "and" => "AND",
                "or" => "OR",
                "not" if call.args.is_empty() => "NOT",
                "is_null" | "is_none" if call.args.is_empty() => "IS NULL",
                "is_not_null" | "is_some" if call.args.is_empty() => "IS NOT NULL",
                _ => {
                    let error = syn::Error::new_spanned(&call.method, "unknown field predicate");
                    return Err(scalar::rejected(fields, &mut ctx.bindings, expr, error));
                }
            };
            let rhs = match op {
                "NOT" | "IS NULL" | "IS NOT NULL" => None,
                _ => Some(one(&call.args, call)?),
            };
            (&*call.receiver, op, rhs)
        }
        syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Bool(lit),
            attrs,
        }) if attrs.is_empty() => return Ok(lit.value.to_string()),
        _ => {
            let error = syn::Error::new_spanned(expr, "expected a typed field predicate");
            return Err(scalar::rejected(fields, &mut ctx.bindings, expr, error));
        }
    };
    match (op, right) {
        ("AND" | "OR", Some(right)) => {
            let left = predicate(ctx, origin, left, fields, None)?;
            let right = predicate(ctx, origin, right, fields, None)?;
            Ok(format!("({left} {op} {right})"))
        }
        ("NOT", _) => Ok(format!(
            "NOT ({})",
            predicate(ctx, origin, left, fields, None)?
        )),
        (_, right) => {
            let (column, ty) = if let Some(group) = &fields.group
                && let syn::Expr::MethodCall(call) = ungroup(left)
                && call.method == "count"
                && call.args.is_empty()
                && call.turbofish.is_none()
                && let Some(id) = crate::ext::expr_ident(&call.receiver)
                && *group == crate::ext::name(id)
            {
                ("COUNT(*)".to_owned(), syn::parse_quote!(i64))
            } else {
                fields.operand(left, &mut ctx.bindings)?
            };
            let Some(right) = right else {
                ctx.bindings
                    .checks
                    .extend(same(&quote!(::core::option::Option<_>), &ty, expr));
                return Ok(format!("{column} {op}"));
            };
            let base = scalar::basis(&ty, ctx.bindings.dialect);
            if matches!(op, "LIKE" | "GLOB") {
                ctx.bindings
                    .checks
                    .extend(quote! { let _ = <#base as ::core::borrow::Borrow<str>>::borrow; });
            }
            Ok(format!(
                "{column} {op} {}",
                ctx.bindings.comparison(&base, right, fields)?
            ))
        }
    }
}
