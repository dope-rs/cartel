pub(in crate::plan) mod agg;
pub(in crate::plan) mod project;
mod qualify;
pub(in crate::plan) mod select;
pub(in crate::plan) mod set;
pub(in crate::plan) mod window;

pub(in crate::plan) use qualify::Qualify;

use crate::emit::token::{FROM, fragment};
use proc_macro2::TokenStream;

fn from(
    state: &mut super::State<'_, '_>,
    source: &crate::shape::QuerySource<'_>,
) -> syn::Result<(TokenStream, Vec<TokenStream>)> {
    let mut groups = TokenStream::new();
    let mut parts = vec![fragment(FROM)];
    parts.extend(source.render_base());
    for (index, join) in source.joins.iter().enumerate() {
        parts.push(join.kind.sql_ref());
        if join.kind.is_lateral() {
            project::lateral(state, join, index, source, &mut groups, &mut parts)?;
        } else {
            parts.extend(source.render_join(index, join));
            parts.push(fragment(" ON "));
            let scope = crate::pred::RowScope::for_join_on(source, index)?;
            state
                .predicate(Some(join.on.body), &scope, true)?
                .join_into(&mut parts)?;
        }
    }
    Ok((groups, parts))
}

fn statement(head: &[TokenStream], groups: TokenStream, tail: &[TokenStream]) -> TokenStream {
    if groups.is_empty() {
        return quote::quote! { &[#(#head,)* #(#tail),*], };
    }
    quote::quote! { &[#(#head),*], #groups &[#(#tail),*], }
}
