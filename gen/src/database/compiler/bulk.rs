use crate::database::{
    Dialect,
    compiler::{Compiler, expr, source::Origin},
    model::Scope,
    one,
    select::{Write, append},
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
) -> syn::Result<(Scope<'a>, TokenStream)> {
    let invalid =
        || syn::Error::new_spanned(input, "filter_each takes PostgreSQL arrays and a predicate");
    let mut arrays = input.args.pairs();
    let filter = arrays.next_back().ok_or_else(invalid)?.into_value();
    if arrays.len() != 1
        || !matches!(ctx.bindings.dialect, Dialect::Postgres)
        || !input.attrs.is_empty()
        || !method.arguments.is_none()
        || call.turbofish.is_some()
    {
        return Err(invalid());
    }
    let row = Scope::Model(ctx.model(&table.ident)?, origin.base, false);
    let args = &input.args[0];
    if let syn::Expr::Tuple(tuple) = args
        && tuple.attrs.is_empty()
    {
        arrays = tuple.elems.pairs();
    }
    let arity = arrays.len();
    if arity == 0 {
        return Err(syn::Error::new_spanned(
            args,
            "filter_each needs at least one array",
        ));
    }
    let mut captures = Vec::with_capacity(arity);
    for pair in arrays {
        let (ty, sql) = ctx.bindings.capture::<true>(pair.into_value())?;
        captures.push((ty.clone(), sql));
    }
    let inputs = captures
        .iter()
        .enumerate()
        .map(|(i, arg)| Scope::Value(i, &arg.0))
        .collect::<Vec<_>>();
    let fields = iter::once(&row).chain(&inputs).collect::<Vec<_>>();
    let (bound, body) = ctx.bindings.closure(filter, &fields, origin.outer)?;
    let test = expr::predicate(ctx, origin, body, &bound, None)?;
    let write = one(&call.args, call)?;
    let (bound, body) = ctx.bindings.closure(write, &fields, origin.outer)?;
    let mut set = String::new();
    ctx.bindings.writes::<false>(body, &bound, &mut set, None)?;
    let mut sql = format!("UPDATE {} SET {set} FROM UNNEST(", row.source());
    append(&mut sql, "", ",", captures.iter().map(|arg| &arg.1));
    sql.push_str(") AS input(f0");
    for index in 1..arity {
        sql += &format!(",f{index}");
    }
    sql.push(')');
    ctx.select.change = Some(Write::Final(sql));
    ctx.select.predicates.push(test);
    Ok((row, quote!(())))
}
