use crate::database::{
    bindings::{Bindings, same, ungroup},
    fields::Fields,
    scalar::{base, literal, result},
};
use quote::{quote, quote_spanned};
use std::num::NonZeroUsize;
use syn::spanned::Spanned as _;

pub(in crate::database) fn syntax(expr: &syn::Expr) -> Option<&syn::ExprArray> {
    let expr = match ungroup(expr) {
        syn::Expr::Reference(borrow) if borrow.attrs.is_empty() && borrow.mutability.is_none() => {
            ungroup(&borrow.expr)
        }
        expr => expr,
    };
    match expr {
        syn::Expr::Array(array) if array.attrs.is_empty() => Some(array),
        _ => None,
    }
}

pub(in crate::database) fn construct(
    fields: &Fields<'_>,
    array: &syn::ExprArray,
    binds: &mut Bindings,
) -> syn::Result<(String, syn::Type)> {
    dimension(fields, array, binds, &mut [None; 6])
}

fn member(
    fields: &Fields<'_>,
    expr: &syn::Expr,
    binds: &mut Bindings,
    extents: &mut [Option<NonZeroUsize>],
) -> syn::Result<(String, syn::Type)> {
    match syntax(expr) {
        Some(array) => dimension(fields, array, binds, extents),
        None => fields.operand(expr, binds),
    }
}

fn dimension(
    fields: &Fields<'_>,
    array: &syn::ExprArray,
    binds: &mut Bindings,
    extents: &mut [Option<NonZeroUsize>],
) -> syn::Result<(String, syn::Type)> {
    let elements = &array.elems;
    let Some(width) = NonZeroUsize::new(elements.len()) else {
        return Err(syn::Error::new_spanned(
            array,
            "empty PostgreSQL array needs an element type",
        ));
    };
    let Some((current, inner)) = extents.split_first_mut() else {
        return Err(syn::Error::new_spanned(
            array,
            "PostgreSQL arrays have at most six dimensions",
        ));
    };
    if current
        .replace(width)
        .is_some_and(|previous| previous != width)
    {
        return Err(syn::Error::new_spanned(
            array,
            "PostgreSQL array dimensions must match",
        ));
    }
    let position = elements
        .iter()
        .position(|expr| !literal::is_contextual(expr))
        .unwrap_or_default();
    let initial = member(fields, &elements[position], binds, inner)?;
    let base_ty = base(&initial.1);
    let item = quote!(::cartel_pg::expr::Item);
    let element: syn::Type = syn::parse_quote!(<#base_ty as #item>::Member);
    let mut anchor = Some(initial);
    let mut types = Vec::with_capacity(elements.len());
    let mut sql = String::from("ARRAY[");
    for (index, expr) in elements.iter().enumerate() {
        let (value, ty) = if index == position {
            let Some(value) = anchor.take() else {
                unreachable!("anchor")
            };
            value
        } else if literal::is_contextual(expr) {
            literal::lower(expr, binds, Some(&base_ty))?
        } else {
            let value = member(fields, expr, binds, inner)?;
            let base = base(&value.1);
            binds
                .checks
                .extend(same(&element, &quote!(<#base as #item>::Member), expr));
            value
        };
        if index != 0 {
            sql.push(',');
        }
        sql.push_str(&value);
        types.push(ty);
    }
    sql.push(']');
    let member = result(element, &types, false);
    Ok((sql, syn::parse_quote!(::std::vec::Vec<#member>)))
}

pub(in crate::database) fn subscript(
    fields: &Fields<'_>,
    index: &syn::ExprIndex,
    binds: &mut Bindings,
) -> syn::Result<(String, syn::Type)> {
    let (sql, source) = indices(fields, index, binds)?;
    let array = base(&source);
    let ty = syn::parse_quote!(::core::option::Option<<#array as ::cartel_pg::expr::Array>::Item>);
    Ok((sql, ty))
}

fn indices(
    fields: &Fields<'_>,
    index: &syn::ExprIndex,
    binds: &mut Bindings,
) -> syn::Result<(String, syn::Type)> {
    let (mut sql, source) = match ungroup(&index.expr) {
        syn::Expr::Index(previous) if previous.attrs.is_empty() => {
            indices(fields, previous, binds)?
        }
        expr => {
            let (sql, source) = fields.operand(expr, binds)?;
            (format!("({sql})"), source)
        }
    };
    let position = match ungroup(&index.index) {
        syn::Expr::Lit(syn::ExprLit {
            attrs,
            lit: syn::Lit::Int(n),
        }) if attrs.is_empty() && n.suffix() == "usize" => n.base10_parse::<i32>()?.to_string(),
        expr => {
            let (sql, position) = fields.operand(expr, binds)?;
            let ty = base(&position);
            binds.checks.extend(quote_spanned!(expr.span()=> {
                fn integer<T: ::cartel_pg::expr::builtin::Integer>() {} let _ = integer::<#ty>;
            }));
            sql
        }
    };
    sql.push('[');
    sql.push_str(&position);
    sql.push(']');
    Ok((sql, source))
}
