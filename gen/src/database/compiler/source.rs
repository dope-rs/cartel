use crate::database::{
    Argument, Dialect, Models,
    compiler::{Compiler, expr},
    fields::Fields,
    model::{Model, Scope},
    one,
    select::{Join, JoinKind, Select, Write},
};
use crate::ext;
use quote::quote;
use std::{mem, ptr};
use syn::{Ident, punctuated::Punctuated};

pub(super) fn resolve<'a>(
    models: &'a Models,
    owner: (Option<usize>, &Ident),
    id: &Ident,
) -> Option<(&'a Model, Ident)> {
    let key = id.to_string();
    if key == "Self" {
        let slot = owner.0?;
        let mut written = owner.1.clone();
        written.set_span(written.span().located_at(id.span()));
        Some((&models.entries[slot], written))
    } else {
        let &(_, slot) = models.names.get(ext::unraw(&key))?;
        Some((&models.entries[slot?], id.clone()))
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct Origin<'s> {
    pub(super) outer: &'s [Argument<'s>],
    pub(super) base: usize,
}

pub(super) fn nested<'a>(
    ctx: &mut Compiler<'a>,
    origin: Origin<'_>,
    fields: &Fields<'_>,
    expr: &syn::Expr,
) -> syn::Result<(Select, Scope<'a>, proc_macro2::TokenStream)> {
    let parent = mem::take(&mut ctx.select);
    let outer = fields.arguments.as_slice();
    let base = outer
        .iter()
        .map(|arg| arg.2.last_alias())
        .max()
        .unwrap_or(origin.base)
        + 1;
    let (scope, shape) = ctx.query(expr, Origin { outer, base })?;
    let nested = mem::replace(&mut ctx.select, parent);
    if nested.change.is_some() {
        return Err(syn::Error::new_spanned(expr, "nested queries read rows"));
    }
    Ok((nested, scope, shape))
}

pub(super) fn declare(
    ctx: &mut Compiler<'_>,
    locals: &[syn::Stmt],
    origin: Origin<'_>,
    with: &mut String,
) -> syn::Result<()> {
    for stmt in locals {
        let syn::Stmt::Local(local) = stmt else {
            return Err(syn::Error::new_spanned(stmt, "expected a CTE binding"));
        };
        let syn::Pat::Ident(id) = &local.pat else {
            return Err(syn::Error::new_spanned(local, "expected a CTE name"));
        };
        let Some(init) = &local.init else {
            return Err(syn::Error::new_spanned(local, "expected a CTE query"));
        };
        let syn::Expr::MethodCall(cte) = &*init.expr else {
            return Err(syn::Error::new_spanned(
                init.expr.as_ref(),
                "expected cte()",
            ));
        };
        let name = ext::name(&id.ident);
        if !ext::is_plain(id)
            || cte.method != "cte"
            || !cte.args.is_empty()
            || cte.turbofish.is_some()
            || init.diverge.is_some()
            || !local.attrs.is_empty()
            || ctx.ctes.iter().any(|cte| cte.0 == name)
            || ctx.bindings.models.entries.iter().any(|model| {
                if model.is_import() {
                    let owner = &model.name;
                    ctx.bindings.checks.extend(quote!(assert!(
                        !<#owner as ::cartel_pg::sql::Table>::TABLE.eq_ignore_ascii_case(#name),
                        "invalid or shadowed CTE binding"
                    );));
                    false
                } else {
                    model.table.eq_ignore_ascii_case(&name)
                }
            })
        {
            return Err(syn::Error::new_spanned(
                local,
                "invalid or shadowed CTE binding",
            ));
        }
        let source = &cte.receiver;
        let (scope, _) = ctx.query(source, origin)?;
        let Scope::Model((model, _), ..) = scope else {
            return Err(syn::Error::new_spanned(cte, "a CTE binds one model"));
        };
        let reason = "a CTE binds a complete model query";
        if !ctx.select.is_full(&scope, &mut ctx.bindings, reason) {
            return Err(syn::Error::new_spanned(cte, reason));
        }
        let sql =
            mem::take(&mut ctx.select).sql(&scope, false, ctx.bindings.dialect, source, None)?;
        let prefix = if with.is_empty() { "WITH \"" } else { ",\"" };
        with.extend([prefix, &name, "\" AS (", &sql, ")"]);
        ctx.ctes.push((name, model));
    }
    Ok(())
}

pub(super) fn insert_from(
    ctx: &mut Compiler<'_>,
    target: &Scope<'_>,
    args: &Punctuated<syn::Expr, syn::Token![,]>,
    origin: Origin<'_>,
    at: &syn::Expr,
) -> syn::Result<()> {
    let (Some(source), Some(mapping), 2) = (args.get(0), args.get(1), args.len()) else {
        return Err(syn::Error::new_spanned(
            at,
            "insert_from takes a query and an assignment closure",
        ));
    };
    let (scope, _) = ctx.query(source, origin)?;
    let reason = "insert_from requires an unfinished source query";
    if ctx.select.source.compound.is_some()
        || ctx.select.group.key.is_some()
        || !ctx.select.is_full(&scope, &mut ctx.bindings, reason)
    {
        return Err(syn::Error::new_spanned(source, reason));
    }
    let (mut fields, body) = ctx
        .bindings
        .closure(mapping, &[target, &scope], origin.outer)?;
    fields.write_only = Some(target);
    let mut keys = String::new();
    let mut values = String::new();
    ctx.bindings
        .writes::<false>(body, &fields, &mut keys, Some(&mut values))?;
    ctx.select.fields = vec![values];
    if ctx.select.predicates.is_empty() && matches!(ctx.bindings.dialect, Dialect::Sqlite) {
        ctx.select.predicates.push("TRUE".into());
    }
    let sql = mem::take(&mut ctx.select).sql(&scope, false, ctx.bindings.dialect, source, None)?;
    ctx.select.change = Some(Write::Insert(format!(
        "INSERT INTO {} ({keys}) {sql}",
        target.source()
    )));
    Ok(())
}

pub(super) fn join<'a>(
    ctx: &mut Compiler<'a>,
    origin: Origin<'_>,
    (mut left, shape): (Scope<'a>, proc_macro2::TokenStream),
    (kind, variant, span): (JoinKind, &str, proc_macro2::Span),
    types: Option<&syn::AngleBracketedGenericArguments>,
    closure: &syn::Expr,
    at: &syn::Expr,
) -> syn::Result<(Scope<'a>, proc_macro2::TokenStream)> {
    if ctx.select.change.is_some() {
        return Err(syn::Error::new_spanned(at, "join precedes the write"));
    }
    let types = types.ok_or_else(|| syn::Error::new_spanned(at, "join names its model type"))?;
    let syn::GenericArgument::Type(syn::Type::Path(path)) = one(&types.args, at)? else {
        return Err(syn::Error::new_spanned(types, "join names one model type"));
    };
    let (None, [], Some(id)) = (&path.qself, path.attrs.as_slice(), path.path.get_ident()) else {
        return Err(syn::Error::new_spanned(path, "join names a declared model"));
    };
    let (joined, written) = ctx.model(id)?;
    let outer = matches!(
        kind,
        JoinKind::Left | JoinKind::Full | JoinKind::LeftLateral
    );
    let model = &joined.name;
    let input = if outer {
        quote!(::core::option::Option<*mut #model>)
    } else {
        quote!(*mut #model)
    };
    let root = ctx.bindings.root;
    let variant = syn::Ident::new(variant, span);
    ctx.bindings.checks.extend(quote!(
        let _: fn(_, #input) -> _ = #root::sql::Join::<(), *mut #written>::#variant;
    ));
    let alias = origin.base + ctx.select.source.joins.len() + 1;
    let mut right = Scope::Model((joined, written), alias, false);
    let (relation, on) = if matches!(kind, JoinKind::Lateral | JoinKind::LeftLateral) {
        if !matches!(ctx.bindings.dialect, Dialect::Postgres) {
            return Err(syn::Error::new_spanned(
                at,
                "lateral join requires PostgreSQL",
            ));
        }
        let (fields, body) = ctx.bindings.closure(closure, &[&left], origin.outer)?;
        let (select, scope, _) = nested(ctx, origin, &fields, body)?;
        let reason = "lateral join selects the declared model";
        if !matches!(&scope, Scope::Model((actual, _), ..) if ptr::eq(*actual, joined))
            || !select.is_full(&scope, &mut ctx.bindings, reason)
        {
            return Err(syn::Error::new_spanned(body, reason));
        }
        let sql = select.sql(&scope, false, ctx.bindings.dialect, body, None)?;
        (format!("({sql}) AS q{alias}"), "TRUE".into())
    } else {
        let (fields, body) = ctx
            .bindings
            .closure(closure, &[&left, &right], origin.outer)?;
        (
            right.source(),
            expr::predicate(ctx, origin, body, &fields, None)?,
        )
    };
    if outer {
        right.outer();
    }
    let shape = if matches!(kind, JoinKind::Right | JoinKind::Full) {
        left.outer();
        quote!(::core::option::Option<#shape>)
    } else {
        shape
    };
    ctx.select.source.joins.push(Join { kind, relation, on });
    if !ctx.select.fields.is_empty() {
        right.columns(&mut ctx.select.fields, true);
    }
    let rhs = right.row(None);
    Ok((Scope::Pair(Box::new([left, right])), quote!((#shape, #rhs))))
}

pub(super) fn operation(
    call: &syn::ExprCall,
) -> syn::Result<(&syn::PathSegment, &syn::PathSegment)> {
    let syn::Expr::Path(path) = call.func.as_ref() else {
        return Err(syn::Error::new_spanned(call, "query starts from a model"));
    };
    let parts = &path.path.segments;
    let invalid = match (parts.get(0), parts.len()) {
        (Some(table), 2)
            if path.qself.is_none()
                && path.attrs.is_empty()
                && path.path.leading_colon.is_none()
                && table.arguments.is_none() =>
        {
            return Ok((table, &parts[1]));
        }
        (_, 2) => "model is declared in this database module",
        _ => "query starts from Model::operation",
    };
    Err(syn::Error::new_spanned(path, invalid))
}
