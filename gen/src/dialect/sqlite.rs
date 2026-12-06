use crate::{backend, dialect::param};
use proc_macro2::TokenStream;
use quote::quote;
use std::num::NonZeroI32;

pub(crate) struct Entry {
    pub(crate) path: TokenStream,
    pub(crate) statement: Option<syn::Ident>,
}

pub(crate) fn schema(attr: &syn::Attribute) -> syn::Result<TokenStream> {
    let mut version = None;
    let mut ddl = None;
    attr.parse_nested_meta(|meta| {
        if meta.path.is_ident("version") && version.is_none() {
            let lit: syn::LitInt = meta.value()?.parse()?;
            version = Some(lit.base10_parse::<NonZeroI32>()?.get());
        } else if meta.path.is_ident("from_zero") && ddl.is_none() {
            ddl = Some(meta.value()?.parse::<syn::Expr>()?);
        } else {
            return Err(meta.error("expected one version and one from_zero declaration"));
        }
        Ok(())
    })?;
    let (Some(version), Some(ddl)) = (version, ddl) else {
        return Err(syn::Error::new_spanned(
            attr,
            "version and from_zero are both required",
        ));
    };
    Ok(quote! {
        const SCHEMA: ::core::option::Option<&::cartel_sqlite::Schema<'_>> = Some(&const {
            if let Some(version) = ::core::num::NonZeroI32::new(#version)
                && let Ok(schema) = ::cartel_sqlite::Schema::from_zero(version, #ddl)
            {
                schema
            } else {
                panic!("invalid schema SQL")
            }
        });
    })
}

pub(crate) fn catalogue(name: &syn::Ident, entries: &[Entry], schema: TokenStream) -> TokenStream {
    let values = entries.iter().map(|entry| &entry.path);
    let decls = entries.iter().enumerate().filter_map(|(slot, entry)| {
        entry.statement.as_ref().map(|name| {
            quote! {
                pub const #name: ::cartel_sqlite::Statement<Self, #slot> =
                    ::cartel_sqlite::Statement::of();
            }
        })
    });
    quote! {
        impl ::cartel_sqlite::Catalog for #name {
            #schema
            const STATEMENTS: &[::cartel_sqlite::Entry<'_>] = &[#(#values,)*];
        }
        impl #name { #(#decls)* }
    }
}

pub(crate) fn emit_query(
    mut code: backend::Query,
    owner: &syn::Type,
    query: &syn::Ident,
    fun: &syn::ImplItemFn,
    access: &syn::Visibility,
    schema: &TokenStream,
    slot: usize,
) -> syn::Result<TokenStream> {
    let method = &fun.sig.ident;
    let vis = &fun.vis;
    let attrs = &fun.attrs;
    let names = &mut code.names;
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
    let (shape, mut values, bound) = param::inputs(&mut params, &input, None);
    let bound = bound.into_iter();
    let decls = params.iter().map(|(id, ty)| quote!(#id: #ty));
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
            {
                ::cartel_sqlite::Statement::<#schema, #slot>::of()
                    .run::<#output, #depth>(#client, #target, #values)
            }
        }
    })
}
