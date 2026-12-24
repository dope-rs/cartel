use crate::{
    database::{self, compiler, scalar},
    ext,
};
use std::num;

pub(crate) fn syntax(expr: &syn::Expr) -> Option<&syn::ExprArray> {
    let array = match expr {
        syn::Expr::Array(array) => array,
        syn::Expr::Reference(r) if let syn::Expr::Array(array) = ext::ungroup(&r.expr) => {
            use crate::ext::shared;
            shared(r)?;
            array
        }
        _ => return None,
    };
    array.attrs.is_empty().then_some(array)
}

pub(crate) fn build(
    fields: &database::fields::Fields<'_>,
    array: &syn::ExprArray,
    ctx: &mut compiler::Compiler,
) -> syn::Result<(database::sql::Sql, syn::Type)> {
    axis(fields, array, ctx, &mut [None; 6])
}

fn axis(
    fields: &database::fields::Fields<'_>,
    array: &syn::ExprArray,
    ctx: &mut compiler::Compiler,
    extents: &mut [Option<num::NonZeroUsize>],
) -> syn::Result<(database::sql::Sql, syn::Type)> {
    use crate::{
        database::scalar::{literal::Literal, merge, wrap},
        ext::reject,
    };
    let dialect = ctx.dialect;
    let mut terms = array.elems.iter().map(Literal::new);
    let mut prefix = Vec::new();
    let anchor = loop {
        match terms.next() {
            Some(term) if term.is_auto() => prefix.push(term),
            other => break other,
        }
    };
    let width = num::NonZeroUsize::new(array.elems.len());
    let (width, before, first, after) = match (width, &anchor, prefix.as_slice()) {
        (Some(width), Some(term), before) => (width, before, term, &[][..]),
        (Some(width), None, [head, tail @ ..]) => (width, &[][..], head, tail),
        _ => return reject(array, "empty PostgreSQL array needs an element type"),
    };
    let Some((current, inner)) = extents.split_first_mut() else {
        return reject(array, "PostgreSQL arrays have at most six dimensions");
    };
    if *current.get_or_insert(width) != width {
        return reject(array, "PostgreSQL array dimensions must match");
    }
    fn member(
        fields: &database::fields::Fields<'_>,
        term: &Literal<'_>,
        ctx: &mut compiler::Compiler,
        inner: &mut [Option<num::NonZeroUsize>],
    ) -> syn::Result<(database::sql::Sql, syn::Type)> {
        if let Some(array) = syntax(term.expr) {
            return axis(fields, array, ctx, inner);
        }
        term.operand(fields, ctx, None)
    }
    let (value, ty) = member(fields, first, ctx, inner)?;
    let source = scalar::base(&ty, dialect);
    let item = quote::quote!(#dialect::sql::Takes<#dialect::expr::Plain>);
    let element = quote::quote!(<#source as #item>::Gives);
    let mut sql = database::sql::Sql::from("ARRAY[");
    for term in before {
        sql += term.operand(fields, ctx, Some(&source))?.0;
        sql += ",";
    }
    sql += value;
    for term in after {
        sql += ",";
        sql += term.operand(fields, ctx, Some(&source))?.0;
    }
    let mut null = merge(dialect, None, &ty, false);
    for term in terms {
        let (value, ty) = if term.is_auto() {
            term.operand(fields, ctx, Some(&source))?
        } else {
            use crate::database::bindings::same;
            let value = member(fields, &term, ctx, inner)?;
            let base = scalar::base(&value.1, dialect);
            ctx.checks.extend(same(
                &element,
                &quote::quote!(<#base as #item>::Gives),
                term.expr,
            ));
            value
        };
        sql += ",";
        sql += value;
        null = merge(dialect, Some(null), &ty, false);
    }
    let member = wrap(dialect, element, null);
    Ok((
        sql + "]",
        syn::Type::Verbatim(quote::quote!(::std::vec::Vec<#member>)),
    ))
}

pub(crate) fn access(
    fields: &database::fields::Fields<'_>,
    index: &syn::ExprIndex,
    ctx: &mut compiler::Compiler,
) -> syn::Result<(database::sql::Sql, syn::Type)> {
    let dialect = ctx.dialect;
    let mut keys = vec![&*index.index];
    let mut head = ext::ungroup(&index.expr);
    while let syn::Expr::Index(inner) = head
        && inner.attrs.is_empty()
    {
        keys.push(&inner.index);
        head = ext::ungroup(&inner.expr);
    }
    let (value, ty) = fields.expr(head, ctx)?;
    let source = scalar::base(&ty, dialect);
    let json = quote::quote!(<#source as #dialect::value::Param>::TYPE ==
        <#dialect::o3::data::bytes::json::Raw<::std::string::String> as #dialect::value::Param>::TYPE);
    let mut sql = database::sql::Sql::from("(") + value;
    let mut item = ty;
    for (i, key) in keys.into_iter().rev().enumerate() {
        use crate::database::scalar::literal::bare;
        use syn::{Lit, parse_quote};
        let key = ext::ungroup(key);
        let (position, ty) = match bare(key) {
            Some(Lit::Str(s)) => {
                use crate::database::scalar::literal::text;
                let (sql, ty, _) = text(s, true, false)?;
                (sql, ty)
            }
            Some(Lit::Int(n)) if n.suffix() == "usize" => (
                n.base10_parse::<i32>()?.to_string().into(),
                parse_quote!(i32),
            ),
            _ => fields.expr(key, ctx)?,
        };
        let ty = scalar::base(&ty, dialect);
        let cell =
            quote::quote!(<#source as #dialect::sql::Takes<#dialect::expr::Index<#ty>>>::Gives);
        if i == 0 {
            item = syn::Type::Verbatim(quote::quote!(::core::option::Option<#cell>));
        } else {
            ctx.checks.extend(quote::quote!(let _: #cell;));
        }
        let open = if i == 0 { ")[" } else { "[" };
        sql += database::sql::Sql::fragment(quote::quote!(if #json { " -> " } else { #open }));
        sql += position;
        sql += database::sql::Sql::fragment(quote::quote!(if #json { "" } else { "]" }));
    }
    sql += database::sql::Sql::fragment(quote::quote!(if #json { ")" } else { "" }));
    Ok((sql, item))
}
