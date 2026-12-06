use crate::database::{
    Dialect,
    compiler::{Compiler, expr},
};
use crate::{
    backend::Mode,
    database::{
        Argument,
        fields::Fields,
        model::Scope,
        one,
        select::{Select, Write},
    },
};
use std::mem;
use syn::punctuated::Punctuated;

#[derive(Clone, Copy)]
pub(super) struct Origin<'s> {
    pub(super) owner: &'s syn::Ident,
    pub(super) outer: &'s [Argument<'s>],
    pub(super) base: usize,
}

pub(super) fn nested<'a>(
    ctx: &mut Compiler<'a>,
    origin: Origin<'_>,
    fields: &Fields<'_>,
    expr: &syn::Expr,
) -> syn::Result<(Select, Scope<'a>, proc_macro2::TokenStream, Option<Mode>)> {
    let parent = mem::take(&mut ctx.select);
    let base = fields
        .arguments
        .iter()
        .map(|(_id, scope)| scope.last_alias())
        .max()
        .unwrap_or(origin.base)
        + 1;
    let (scope, shape, mode) = ctx.query(
        expr,
        Origin {
            owner: origin.owner,
            outer: &fields.arguments,
            base,
        },
    )?;
    let nested = mem::replace(&mut ctx.select, parent);
    if nested.change.is_some() {
        return Err(syn::Error::new_spanned(expr, "nested queries read rows"));
    }
    Ok((nested, scope, shape, mode))
}

pub(super) fn declare(
    ctx: &mut Compiler<'_>,
    locals: &[syn::Stmt],
    origin: Origin<'_>,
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
        if !crate::ext::is_plain(id)
            || cte.method != "cte"
            || !cte.args.is_empty()
            || cte.turbofish.is_some()
            || init.diverge.is_some()
            || !local.attrs.is_empty()
            || ctx.ctes.iter().any(|cte| cte.0 == id.ident)
            || ctx.models.iter().any(|model| model.is_named(&id.ident))
        {
            return Err(syn::Error::new_spanned(
                local,
                "invalid or shadowed CTE binding",
            ));
        }
        let (scope, _, mode) = ctx.query(&cte.receiver, origin)?;
        let Scope::Model(model, _, _) = scope else {
            return Err(syn::Error::new_spanned(cte, "a CTE binds one model"));
        };
        if !ctx.select.is_full(&scope, mode) {
            return Err(syn::Error::new_spanned(
                cte,
                "a CTE binds a complete model query",
            ));
        }
        let sql = mem::take(&mut ctx.select).sql(
            &scope,
            Mode::All,
            ctx.bindings.dialect,
            &cte.receiver,
        )?;
        ctx.ctes.push((id.ident.clone(), model, sql));
    }
    Ok(())
}

pub(super) fn model<'a>(
    ctx: &Compiler<'a>,
    name: &syn::Ident,
    owner: &syn::Ident,
    alias: usize,
) -> syn::Result<Scope<'a>> {
    let name = if name == "Self" { owner } else { name };
    let model = ctx
        .models
        .iter()
        .find(|model| model.name == *name)
        .ok_or_else(|| syn::Error::new_spanned(name, "unknown database model"))?;
    Ok(Scope::Model(model, alias, false))
}

pub(super) fn insert_from(
    ctx: &mut Compiler<'_>,
    target: &Scope<'_>,
    args: &Punctuated<syn::Expr, syn::Token![,]>,
    origin: Origin<'_>,
    at: &syn::Expr,
) -> syn::Result<()> {
    let mut args = args.iter();
    let (Some(source), Some(mapping), None) = (args.next(), args.next(), args.next()) else {
        return Err(syn::Error::new_spanned(
            at,
            "insert_from takes a query and an assignment closure",
        ));
    };
    ctx.select = Default::default();
    let (scope, _, mode) = ctx.query(source, origin)?;
    if ctx.select.source.compound.is_some()
        || ctx.select.group.key.is_some()
        || !ctx.select.is_full(&scope, mode)
    {
        return Err(syn::Error::new_spanned(
            source,
            "insert_from requires an unfinished source query",
        ));
    }
    let (fields, body) = ctx
        .bindings
        .closure(mapping, target, Some(&scope), origin.outer)?;
    let mut keys = String::new();
    let mut values = String::new();
    ctx.bindings
        .writes::<false>(body, &fields, &mut keys, Some(&mut values))?;
    ctx.select.fields = vec![values];
    if ctx.select.predicates.is_empty() && matches!(ctx.bindings.dialect, Dialect::Sqlite) {
        ctx.select.predicates.push("TRUE".into());
    }
    let sql = mem::take(&mut ctx.select).sql(&scope, Mode::All, ctx.bindings.dialect, source)?;
    ctx.select.change = Some(Write::Insert(format!(
        "INSERT INTO {} ({keys}) {sql}",
        target.source()
    )));
    Ok(())
}

pub(super) fn join_model<'a>(
    ctx: &Compiler<'a>,
    types: Option<&syn::AngleBracketedGenericArguments>,
    origin: Origin<'_>,
    at: &syn::Expr,
) -> syn::Result<Scope<'a>> {
    let Some(types) = types else {
        return Err(syn::Error::new_spanned(at, "join names its model type"));
    };
    let syn::GenericArgument::Type(syn::Type::Path(path)) = one(&types.args, at)? else {
        return Err(syn::Error::new_spanned(types, "join names one model type"));
    };
    let (None, [], Some(id)) = (&path.qself, path.attrs.as_slice(), path.path.get_ident()) else {
        return Err(syn::Error::new_spanned(path, "join names a declared model"));
    };
    model(
        ctx,
        id,
        origin.owner,
        origin.base + ctx.select.source.joins.len() + 1,
    )
}

pub(super) fn join<'a>(
    ctx: &mut Compiler<'a>,
    origin: Origin<'_>,
    (mut left, shape): (Scope<'a>, proc_macro2::TokenStream),
    kind: &str,
    types: Option<&syn::AngleBracketedGenericArguments>,
    closure: &syn::Expr,
    at: &syn::Expr,
) -> syn::Result<(Scope<'a>, proc_macro2::TokenStream, Option<Mode>)> {
    let mut right = join_model(ctx, types, origin, at)?;
    let source = if matches!(kind, "lateral_join" | "lateral_left_join") {
        if !matches!(ctx.bindings.dialect, Dialect::Postgres) {
            return Err(syn::Error::new_spanned(
                at,
                "lateral join requires PostgreSQL",
            ));
        }
        let (fields, body) = ctx.bindings.closure(closure, &left, None, origin.outer)?;
        let (select, scope, _, mode) = nested(ctx, origin, &fields, body)?;
        if !matches!((&scope, &right), (Scope::Model(actual, _, _), Scope::Model(expected, _, _)) if actual.name == expected.name)
            || !select.is_full(&scope, mode)
        {
            return Err(syn::Error::new_spanned(
                body,
                "lateral join selects the declared model",
            ));
        }
        let sql = select.sql(&scope, Mode::All, ctx.bindings.dialect, body)?;
        format!("LATERAL ({sql}) AS q{} ON TRUE", right.last_alias())
    } else {
        let (fields, body) = ctx
            .bindings
            .closure(closure, &left, Some(&right), origin.outer)?;
        let on = expr::predicate(ctx, origin, body, &fields)?;
        format!("{} ON {on}", right.source())
    };
    let (sql_kind, lhs_null, rhs_null) = match kind {
        "left_join" | "lateral_left_join" => ("LEFT", false, true),
        "right_join" => ("RIGHT", true, false),
        "full_join" => ("FULL", true, true),
        _ => ("INNER", false, false),
    };
    if rhs_null {
        right.outer();
    }
    ctx.select
        .source
        .joins
        .push(format!("{sql_kind} JOIN {source}"));
    let shape = if lhs_null {
        left.outer();
        quote::quote!(::core::option::Option<#shape>)
    } else {
        shape
    };
    let rhs = right.columns(&mut ctx.select.fields, true);
    Ok((
        Scope::Pair(Box::new([left, right])),
        quote::quote!((#shape, #rhs)),
        None,
    ))
}

pub(super) fn operation(
    call: &syn::ExprCall,
) -> syn::Result<(&syn::PathSegment, &syn::PathSegment)> {
    let syn::Expr::Path(path) = call.func.as_ref() else {
        return Err(syn::Error::new_spanned(call, "query starts from a model"));
    };
    let mut parts = path.path.segments.iter();
    let (Some(table), Some(method), None) = (parts.next(), parts.next(), parts.next()) else {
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

    Ok((table, method))
}
