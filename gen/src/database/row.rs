use crate::{
    backend,
    database::compiler::{self, model},
    sig,
};

pub(super) fn nest(fields: &[impl quote::ToTokens]) -> proc_macro2::TokenStream {
    use crate::rows::TUPLES;
    if fields.len() <= *TUPLES.end() {
        return quote::quote!((#(#fields,)*));
    }
    let (head, tail) = fields.split_at(TUPLES.end() - 1);
    let last = nest(tail);
    quote::quote!((#(#head,)* #last))
}

pub(super) fn declare(
    ctx: &mut compiler::Compiler<'_>,
    tag: Option<&syn::Path>,
    bound: bool,
    ids: Vec<syn::Ident>,
    fields: Vec<syn::Type>,
    children: Vec<Option<model::Row<model::Model>>>,
) -> (proc_macro2::TokenStream, Option<model::Row<model::Model>>) {
    let (dialect, owner) = (ctx.dialect, ctx.owner);
    let mut path = tag.map(|name| {
        if name.is_ident("Self") {
            owner.clone().into()
        } else {
            name.clone()
        }
    });
    let name = if let Some(name) = &path
        && (name.is_ident(owner) || bound)
    {
        use crate::ext;
        let keys = ids.iter().map(ext::name);
        let slots = 0..ids.len();
        let count = ids.len();
        ctx.checks.extend(quote::quote! {
            assert!(#name::ORDER.len() == #count #(&& #dialect::o3::data::bytes::scan::Equal::matches(
                #name::ORDER[#slots].as_bytes(), #keys.as_bytes()
            ))*, "list every model field in its declaration order");
        });
        path.take()
    } else {
        None
    };
    model::Model::derive(name, path, ids, fields, children)
}

pub(super) fn resolve(
    query: &syn::Path,
    output: &syn::Type,
    (shape, plan): (proc_macro2::TokenStream, Option<model::Row<model::Model>>),
    mode: sig::Mode<'_>,
    dialect: backend::Dialect,
    checks: &mut proc_macro2::TokenStream,
) -> syn::Result<proc_macro2::TokenStream> {
    let project = if let Some(plan) = plan
        && let Some((name, ids, fields)) = plan.literal()
    {
        let layout = nest(&fields);
        let pattern = nest(&ids);
        checks.extend(quote::quote! {
            impl #dialect::sql::Project for #query {
                type Fields = #layout;
                type Row = #name;
                fn project(#pattern: Self::Fields) -> Self::Row {
                    #name { #(#ids,)* }
                }
            }
        });
        Some(quote::quote!(#dialect::sql::Select<#query, #shape>))
    } else {
        None
    };
    mode.answer(query, dialect, output, project, Some(shape), checks)
}
