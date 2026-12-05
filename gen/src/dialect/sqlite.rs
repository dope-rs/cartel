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
            const STATEMENTS: &[::cartel_sqlite::Entry<'_>] = &[#(#values,)*];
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
    let call = names.lifetime("__cartel_call_");
    let rows = names.lifetime("__cartel_rows_");
    let storage = names.lifetime("__cartel_storage_");
    let driver = names.lifetime("__cartel_driver_");
    let source = names.fresh("__CartelSource");
    let depth = names.fresh("__CARTEL_DEPTH_");
    let client = names.fresh("__cartel_client_");
    let args = &code.params.args;
    let arena = names.fresh("__cartel_rows_");
    let binding = code.params.bindings();
    let row = if matches!(code.mode, backend::Mode::Scalar) {
        let row = code.row;
        syn::parse_quote!(Option<#row>)
    } else {
        code.row
    };
    let sql = code.sql;
    let count = code.params.captures.len();
    let mut params = code.params.inputs;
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
    let bound = param::Param::apply(params.iter_mut().map(|(_, ty)| ty), &input).into_iter();
    let decls = params.iter().map(|(id, ty)| quote!(#id: #ty));
    let types = params.iter().map(|(_, ty)| ty);
    let mut shape = quote!(#(#types),*);
    if params.len() != 1 {
        values = quote!((#values));
        shape = quote!((#shape));
    }
    let decl = if params.is_empty() {
        quote!(#access struct #query;)
    } else {
        values = quote!(#query(#values));
        quote! {
            #access struct #query<P = ()>(P);

            impl #(<#bound>)* ::cartel_sqlite::Query<::cartel_sqlite::Statement<#schema, #slot>, #row>
                for #query<#shape>
            {
                fn bindings(&self) -> impl ::cartel_sqlite::Bind {
                    let #args = &self.0;
                    #binding
                }
            }
        }
    };
    Ok(quote! {
        #decl
        impl #query {
            pub const ENTRY: ::cartel_sqlite::Entry<'_> = ::cartel_sqlite::Entry {
                sql: #sql, parameters: #count, columns: #columns,
            };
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
                    .run::<#output, #depth>(#client, #target, #values)
            }
        }
    })
}
