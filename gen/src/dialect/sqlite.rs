use crate::{backend, dialect::param};
use proc_macro2::TokenStream;
use quote::quote;
use std::mem;
use syn::visit::Visit as _;

pub(crate) struct Entry {
    pub(crate) path: TokenStream,
    pub(crate) statement: Option<(syn::Ident, usize)>,
}

pub(crate) fn catalogue(name: &syn::Ident, entries: &[Entry]) -> TokenStream {
    let values = entries.iter().map(|entry| &entry.path);
    let decls = entries.iter().filter_map(|entry| {
        entry.statement.as_ref().map(|(name, slot)| {
            quote! {
                pub const #name: ::cartel_sqlite::Statement<Self, #slot> =
                    ::cartel_sqlite::Statement::of();
            }
        })
    });
    quote! {
        impl ::cartel_sqlite::Catalog for #name {
            const STATEMENTS: &[::cartel_sqlite::Entry] = &[#(#values,)*];
        }
        impl #name { #(#decls)* }
    }
}

pub(crate) fn emit_query(
    mut code: backend::Query,
    owner: &syn::Type,
    query: &syn::Ident,
    method: &syn::Ident,
    vis: &syn::Visibility,
    access: &syn::Visibility,
    attrs: &[syn::Attribute],
    schema: &TokenStream,
    slot: usize,
) -> syn::Result<TokenStream> {
    let mut names = mem::take(&mut code.names);
    names.visit_type(owner);
    names.visit_ident(query);
    let input = names.lifetime("__cartel_input_");
    let borrow = names.lifetime("__cartel_borrow_");
    let call = names.lifetime("__cartel_call_");
    let rows = names.lifetime("__cartel_rows_");
    let storage = names.lifetime("__cartel_storage_");
    let driver = names.lifetime("__cartel_driver_");
    let source = names.fresh("__CartelSource");
    let depth = names.fresh("__CARTEL_DEPTH_");
    let client = names.fresh("__cartel_client_");
    let args = names.fresh("__cartel_arguments_");
    let arena = names.fresh("__cartel_rows_");
    let (_, binding) = code.bindings(&args)?;
    let row = if matches!(code.mode, backend::Mode::Scalar) {
        let row = code.row;
        syn::parse_quote!(Option<#row>)
    } else {
        code.row
    };
    let sql = code.sql;
    let count = code.captures.len();
    let mut params = code.params;
    let (output, result) = match code.mode {
        backend::Mode::One => (
            quote!(::cartel_sqlite::First<#rows, #row, true>),
            quote!(<#row as ::cartel_sqlite::row::raw::Decode>::Borrowed<#rows>),
        ),
        backend::Mode::First => (
            quote!(::cartel_sqlite::First<#rows, #row, false>),
            quote!(Option<<#row as ::cartel_sqlite::row::raw::Decode>::Borrowed<#rows>>),
        ),
        backend::Mode::All => (
            quote!(::cartel_sqlite::Collect<#rows, #row>),
            quote!(&#rows [<#row as ::cartel_sqlite::row::raw::Decode>::Borrowed<#rows>]),
        ),
        backend::Mode::Value => (quote!(::cartel_sqlite::Value<#row, true>), quote!(#row)),
        backend::Mode::OptionalValue | backend::Mode::Scalar => (
            quote!(::cartel_sqlite::Value<#row, false>),
            quote!(Option<#row>),
        ),
        backend::Mode::Command => (quote!(::cartel_sqlite::Command), quote!(())),
        backend::Mode::Required | backend::Mode::Stream => {
            return Err(syn::Error::new_spanned(
                method,
                "SQLite has no required-write or stream result mode",
            ));
        }
    };
    let (lives, arg, capture, target) = if matches!(
        code.mode,
        backend::Mode::One | backend::Mode::First | backend::Mode::All
    ) {
        (
            quote!(#rows, #storage: #rows,),
            quote!(#arena: &#rows mut ::cartel_sqlite::row::Arena<#storage>,),
            quote!(#rows, #storage,),
            quote!(#arena.reborrow()),
        )
    } else {
        (
            TokenStream::new(),
            TokenStream::new(),
            TokenStream::new(),
            quote!(()),
        )
    };
    let columns = if matches!(code.mode, backend::Mode::Command) {
        quote!(0)
    } else {
        quote!(<#row as ::cartel_sqlite::row::raw::Decode>::N_COLS)
    };
    let ids = params.iter().map(|(id, _)| id);
    let mut values = quote!(#(#ids),*);
    let _ = param::Param::apply(params.iter_mut().map(|(_, ty)| ty), &input);
    let decls = params.iter().map(|(id, ty)| quote!(#id: #ty));
    let types = params.iter().map(|(_, ty)| ty);
    let mut shape = quote!(#(#types),*);
    if params.len() != 1 {
        values = quote!((#values));
        shape = quote!((#shape));
    }
    Ok(quote! {
        #access struct #query;
        impl #query {
            pub const ENTRY: ::cartel_sqlite::Entry = ::cartel_sqlite::Entry {
                sql: #sql, parameters: #count, columns: #columns,
            };
        }
        impl ::cartel_sqlite::Query<#schema, #slot> for #query {
            type Params<#input> = #shape;
            type Row = #row;
            fn bind<#borrow, #input>(#args: &#borrow Self::Params<#input>)
                -> impl ::cartel_sqlite::Bind + use<#borrow, #input>
            {
                #binding
            }
        }
        impl #owner {
            #(#attrs)*
            #vis fn #method<#input, #call, #driver: #call, #lives #source, const #depth: usize>(
                #client: &#call mut #source,
                #arg
                #(#decls,)*
            ) -> impl ::cartel_sqlite::Fiber<#driver, Output = Result<#result, ::cartel_sqlite::Error>>
                + use<#input, #call, #driver, #capture #source, #depth>
            where
                #source: ::cartel_sqlite::Source<#driver, #depth, Catalog = #schema>,
                #schema: #driver,
            {
                ::cartel_sqlite::Statement::<#schema, #slot>::of()
                    .request::<#query, #output, #depth>(#client, #values, #target)
            }
        }
    })
}
