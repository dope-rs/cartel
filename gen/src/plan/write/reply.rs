use crate::emit::token::fragment;
use crate::backend;
use crate::emit;
use crate::plan;
use crate::plan::row;
use crate::shape;

use syn::spanned::Spanned as _;

pub(in crate::plan) enum Op {
    Insert,
    Update,
    Delete,
}

pub(in crate::plan) enum Output<'a> {
    Command(bool),
    Rows(shape::Terminator, &'a syn::Type),
}

pub(in crate::plan) fn build<'a>(
    state: &plan::State<'_, '_>,
    mut sql: Vec<proc_macro2::TokenStream>,
    source: &shape::QuerySource<'_>,
    output: Output<'a>,
) -> emit::Plan<'a> {
    let table = &source.primary_path;
    let mut columns = None;
    let (dispatch, n_result_cols, result) = match output {
        Output::Rows(kind, row) => {
            sql.push(fragment(" RETURNING "));
            match state.dialect.kind {
                backend::Kind::Pg => columns = Some(emit::columns(table, source.qualifier(0))),
                backend::Kind::Sqlite => sql.push(quote::quote! { <#table>::__CARTEL_SELECT_COLS }),
            }
            let witness = backend::scope();
            (
                emit::Kind::Rows(kind, row),
                row::View::new(row).cols(),
                kind.result(quote::quote! { #witness.value::<#table>() }),
            )
        }
        Output::Command(required) => (
            emit::Kind::NoRows(required),
            quote::quote!(0u16),
            quote::quote!(()),
        ),
    };
    let mut sql_parts = emit::section(&sql);
    sql_parts.extend(columns);
    emit::Plan {
        sql_parts,
        n_result_cols,
        dispatch,
        result,
    }
}

pub(in crate::plan) fn validate<'a>(
    state: &plan::State<'_, 'a>,
    op: Op,
    ret: shape::Returning,
    table: &syn::Path,
) -> syn::Result<Output<'a>> {
    let required = matches!(ret, shape::Returning::Required);
    if required && !(matches!(op, Op::Update) && matches!(state.dialect.kind, backend::Kind::Pg)) {
        return Err(syn::Error::new(
            table.span(),
            "`.required()` requires a PostgreSQL UPDATE",
        ));
    }
    if matches!(
        (&op, ret),
        (Op::Delete, shape::Returning::One)
            | (Op::Update, shape::Returning::First | shape::Returning::All)
    ) {
        return Err(syn::Error::new(
            table.span(),
            "unsupported mutation outcome",
        ));
    }
    let op = match op {
        Op::Insert => "INSERT",
        Op::Update => "UPDATE",
        Op::Delete => "DELETE",
    };
    let ty = match state.return_type {
        syn::ReturnType::Default => None,
        syn::ReturnType::Type(_, ty) => Some(ty.as_ref()),
    };
    Ok(match ret.expected() {
        None => {
            if let Some(ty) = ty
                && !matches!(ty, syn::Type::Tuple(unit) if unit.elems.is_empty())
            {
                return Err(syn::Error::new(
                    state.return_type.span(),
                    format!(
                        "{op} without `.returning_*()` must return `()` (or omit the return type)"
                    ),
                ));
            }
            Output::Command(required)
        }
        Some(kind) => {
            let Some(ty) = ty else {
                return Err(syn::Error::new(
                    state.return_type.span(),
                    format!(
                        "{op} with `.returning_{}()` requires an explicit return type ({})",
                        kind.method(),
                        kind.syntax(),
                    ),
                ));
            };
            let (actual, row) = shape::Terminator::from_type(ty);
            if actual != kind {
                return Err(syn::Error::new(
                    row.span(),
                    format!(
                        "return type {} does not match `.returning_{}()`; expected {}",
                        actual.syntax(),
                        kind.method(),
                        kind.syntax(),
                    ),
                ));
            }
            Output::Rows(kind, row)
        }
    })
}
