use crate::backend::Mode;
use crate::database::{
    Dialect, bindings,
    compiler::{
        Compiler, expr,
        source::{self, Origin},
    },
    model::Scope,
    one,
    select::Write,
};
use proc_macro2::TokenStream;
use quote::quote;
use std::iter;

pub(super) fn update<'a>(
    ctx: &mut Compiler<'a>,
    origin: Origin<'_>,
    table: &syn::PathSegment,
    method: &syn::PathSegment,
    input: &syn::ExprCall,
    call: &syn::ExprMethodCall,
) -> syn::Result<(Scope<'a>, TokenStream, Option<Mode>)> {
    if !matches!(ctx.bindings.dialect, Dialect::Postgres)
        || !input.attrs.is_empty()
        || !method.arguments.is_none()
        || call.turbofish.is_some()
        || input.args.len() != 2
    {
        return Err(syn::Error::new_spanned(
            input,
            "filter_each takes PostgreSQL arrays and a predicate",
        ));
    }
    let row = source::model(ctx, &table.ident, origin.owner, origin.base)?;
    let args = &input.args[0];
    let sources = match args {
        syn::Expr::Tuple(tuple) if tuple.attrs.is_empty() => tuple.elems.iter().collect::<Vec<_>>(),
        _ => vec![args],
    };
    if sources.is_empty() {
        return Err(syn::Error::new_spanned(
            args,
            "filter_each needs at least one array",
        ));
    }
    let mut types = Vec::with_capacity(sources.len());
    let mut params = Vec::with_capacity(sources.len());
    let mut columns = Vec::with_capacity(sources.len());
    for (index, arg) in sources.into_iter().enumerate() {
        let (ty, slot) = ctx.bindings.slice(arg)?;
        types.push(ty.clone());
        params.push(ctx.bindings.placeholder(slot));
        columns.push(format!("f{index}"));
    }
    let inputs = types
        .iter()
        .enumerate()
        .map(|(i, ty)| Scope::Value(i, ty))
        .collect::<Vec<_>>();
    let fields = iter::once(&row).chain(&inputs).collect::<Vec<_>>();
    let (bound, body) = ctx.bindings.bind(
        bindings::declaration(&input.args[1])?,
        &fields,
        origin.outer,
    )?;
    let test = expr::predicate(ctx, origin, body, &bound)?;
    let write = bindings::declaration(one(&call.args, call)?)?;
    let (bound, body) = ctx.bindings.bind(write, &fields, origin.outer)?;
    let mut set = String::new();
    ctx.bindings.writes::<false>(body, &bound, &mut set, None)?;
    let table = row.source();
    let params = params.join(",");
    let columns = columns.join(",");
    ctx.select.change = Some(Write::Final(format!(
        "UPDATE {table} SET {set} FROM UNNEST({params}) AS input({columns})"
    )));
    ctx.select.predicates.push(test);
    Ok((row, quote!(()), None))
}
