use crate::emit::token::{COMMA, COUNT_STAR, PAREN_CLOSE, SELECT, WHERE, fragment};
use crate::emit;
use crate::plan;
use crate::pred;
use crate::shape;

use syn::spanned::Spanned as _;

use crate::plan::read::Qualify;

pub(in crate::plan) fn build<'a>(
    state: &mut plan::State<'_, 'a>,
    agg: &shape::Aggregate<'_>,
) -> syn::Result<emit::Plan<'a>> {
    agg.qualifiers
        .lock
        .reject("row locking is not supported on aggregate queries")?;
    if !matches!(agg.qualifiers.distinct, shape::qualify::Distinct::None) {
        return Err(syn::Error::new(
            state.return_type.span(),
            "DISTINCT qualifiers are not supported on aggregate queries",
        ));
    }
    let declared = shape::explicit(
        state.return_type,
        "aggregate query needs an explicit return type (e.g. `-> i64` for `.count()`)",
    )?;
    let (kind, row) = shape::Terminator::from_type(declared);
    let dispatch = match kind {
        shape::Terminator::Stream => {
            return Err(syn::Error::new(
                row.span(),
                "aggregate (.count/.sum/.avg/.min/.max) does not support `.stream()` — aggregate returns a single row",
            ));
        }
        _ if agg.group_by.is_none() && matches!(agg.kind, shape::Aggregation::Column(..)) => {
            emit::Kind::Aggregate(declared)
        }
        _ => emit::Kind::Rows(kind, row),
    };
    if let (Some(having), None) = (&agg.having, &agg.group_by) {
        return Err(syn::Error::new(
            having.pred.span(),
            "`.having(...)` requires a preceding `.group_by(...)`",
        ));
    }

    let source = &agg.selection.source;
    let scope = pred::RowScope::for_source(source, &agg.selection.idents)?;
    let group = match &agg.group_by {
        Some(group) => {
            let scope = pred::RowScope::for_source(source, &group.idents)?;
            let mut operand = state.parse(&scope, group.body)?.ok_or_else(|| {
                syn::Error::new(
                    group.body.span(),
                    "`.group_by(...)` body must be a column / arithmetic / function expression",
                )
            })?;
            operand.rust = scope.bound(operand.rust);
            Some(operand)
        }
        None => None,
    };
    let value = match agg.kind.function() {
        Some((name, column)) => {
            let scope = pred::RowScope::for_source(source, &column.idents)?;
            let mut sql = state.parse(&scope, column.body)?.ok_or_else(|| {
                syn::Error::new(
                    column.body.span(),
                    format!(
                        "`.{}(...)` body must be a column / arithmetic / function expression",
                        name.lower(),
                    ),
                )
            })?;
            sql.rust = scope.bound(sql.rust);
            Some((name, sql))
        }
        None => None,
    };
    let having = match &agg.having {
        Some(having) => {
            let scope = pred::RowScope::for_source(source, &having.row_args)?
                .with_agg(having.agg_arg.clone());
            Some(state.predicate(Some(having.pred), &scope, false)?)
        }
        None => None,
    };
    let quals = Qualify::new(&agg.qualifiers, None, &scope, state)?;
    let (from, mut tail) = super::from(state, source)?;

    tail.push(fragment(WHERE));
    tail.extend(
        state
            .predicate(agg.selection.predicate, &scope, false)?
            .tokens(state),
    );

    let witness = crate::backend::scope();
    let result = match (&group, &value) {
        (Some(key), Some((_, operand))) => {
            let key = &key.rust;
            let operand = &operand.rust;
            quote::quote! { #witness.rows((#key, ::core::option::Option::Some(#operand))) }
        }
        (Some(key), None) => {
            let key = &key.rust;
            quote::quote! { #witness.rows((#key, 0i64)) }
        }
        (None, Some((_, operand))) => {
            let operand = &operand.rust;
            quote::quote! {{ let _ = #operand; ::core::option::Option::None }}
        }
        (None, None) => quote::quote!(0i64),
    };
    let mut sql = vec![fragment(SELECT)];
    let columns = if let Some(key) = group {
        tail.push(fragment(" GROUP BY "));
        for part in key.sql.tokens(state) {
            sql.push(part.clone());
            tail.push(part);
        }
        sql.push(fragment(COMMA));
        2u16
    } else {
        1u16
    };
    match value {
        None => sql.push(fragment(COUNT_STAR)),
        Some((name, value)) => {
            let prefix = format!("{}(", name.upper());
            sql.push(quote::quote! { #prefix });
            sql.extend(value.sql.tokens(state));
            sql.push(fragment(PAREN_CLOSE));
        }
    }
    if let Some(having) = having {
        tail.push(fragment(" HAVING "));
        tail.extend(having.tokens(state));
    }
    quals.render_into(state, &mut tail);

    Ok(emit::Plan {
        sql_parts: super::statement(&sql, from, &tail),
        n_result_cols: quote::quote! { #columns },
        dispatch,
        result,
    })
}
