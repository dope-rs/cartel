use crate::emit::token::{COMMA, SELECT, WHERE, fragment};
use crate::backend;
use crate::emit;
use crate::plan;
use crate::plan::row;
use crate::pred;
use crate::shape;
use crate::shape::qualify;

use syn::spanned::Spanned as _;

use crate::ext::ExprExt as _;

use crate::plan::read::{Qualify, project};

pub(in crate::plan) fn build<'a>(
    state: &mut plan::State<'_, 'a>,
    selection: &shape::Selection<'_>,
    proj: Option<&crate::ext::Binding<'_>>,
    explicit_row: Option<&syn::Type>,
    term: shape::Terminator,
    quals: &qualify::State<'_>,
) -> syn::Result<emit::Plan<'a>> {
    let row_ty = term.row(state.return_type, "SELECT queries require an explicit return type")?;

    let source = &selection.source;
    if !source.joins.is_empty() {
        quals.ordered(source.primary_path.span())?;
    }
    let scope = pred::RowScope::for_source(source, &selection.idents)?;

    let (from, mut sql) = super::from(state, source)?;
    if !selection.predicate.is_none_or(syn::Expr::is_true) {
        sql.push(fragment(WHERE));
        sql.extend(
            state
                .predicate(selection.predicate, &scope, false)?
                .tokens(state),
        );
    }

    let qual = Qualify::new(quals, Some(term), &scope, state)?;
    qual.render_into(state, &mut sql);

    let projection = sql.len();
    sql.push(fragment(SELECT));
    let mut columns = proc_macro2::TokenStream::new();
    project::distinct(state, quals, &scope, &mut sql)?;
    let witness = backend::scope();
    let (value, cols) = if let Some(proj) = proj {
        let scope = pred::RowScope::for_source(source, &proj.idents)?;
        let (value, n) = match proj.body {
            syn::Expr::Tuple(tuple) => {
                let mut values = Vec::with_capacity(tuple.elems.len());
                for elem in &tuple.elems {
                    if !values.is_empty() {
                        sql.push(fragment(COMMA));
                    }
                    values.push(project::element(state, elem, &scope, quals.lock, &mut sql)?);
                }
                (quote::quote! { (#(#values,)*) }, values.len())
            }
            elem => (
                project::element(state, elem, &scope, quals.lock, &mut sql)?,
                1,
            ),
        };
        if n == 0 {
            return Err(syn::Error::new(
                row_ty.span(),
                "projection must contain a column",
            ));
        }
        if n > i16::MAX as usize {
            return Err(syn::Error::new(
                row_ty.span(),
                format!(
                    "PostgreSQL row has {n} columns; the maximum is {}",
                    i16::MAX
                ),
            ));
        }
        let n = n as u16;
        (scope.bound(value), quote::quote!(#n))
    } else {
        let table = &source.primary_path;
        let value = if source.joins.is_empty() {
            sql.push(quote::quote! { <#table>::__CARTEL_SELECT_COLS });
            quote::quote! { #witness.value::<#table>() }
        } else {
            row::View::new(row_ty).select(source, state.dialect, &mut columns)?;
            if term == shape::Terminator::All {
                let selected = explicit_row.unwrap_or(row_ty);
                quote::quote! { #witness.value::<#selected>() }
            } else {
                let tables = std::iter::once(table).chain(source.joins.iter().map(|j| j.path));
                quote::quote! { #witness.value::<(#(#tables,)*)>() }
            }
        };
        (value, row::View::new(row_ty).cols())
    };
    columns.extend(from);
    let (tail, head) = sql.split_at(projection);

    Ok(emit::Plan {
        sql_parts: super::statement(head, columns, tail),
        n_result_cols: cols,
        dispatch: emit::Kind::Rows(term, row_ty),
        result: term.result(value),
    })
}
