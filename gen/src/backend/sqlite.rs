use crate::ext;
use syn::parse;

pub(super) fn raw(expr: &syn::Expr) -> proc_macro2::TokenStream {
    quote::quote!({
        const BYTES: [u8; (#expr).len()] = match (#expr).as_bytes().as_array() {
            Some(bytes) => ::sqlite::sql::Words::slots(bytes),
            None => panic!("invalid SQL length"),
        };
        match ::core::str::from_utf8(&BYTES) {
            Ok(sql) => sql,
            Err(_) => panic!("invalid SQLite text"),
        }
    })
}

pub(crate) fn schema(
    args: parse::ParseStream<'_>,
) -> syn::Result<Option<proc_macro2::TokenStream>> {
    let mut version = None;
    let mut steps = None;
    while !args.is_empty() {
        use syn::{Ident, Token};
        let key = args.parse::<Ident>()?;
        args.parse::<Token![=]>()?;
        match key.to_string().as_str() {
            "user_version" if version.is_none() => {
                use syn::LitInt;
                version = Some(args.parse::<LitInt>()?.base10_parse::<i32>()?)
            }
            "migrations" if steps.is_none() => steps = Some(args.parse::<syn::Expr>()?),
            _ => return ext::reject(key, "expected user_version and migrations once"),
        }
        if !args.is_empty() {
            args.parse::<Token![,]>()?;
        }
    }
    match (version, steps) {
        (None, None) => Ok(None),
        (Some(version), Some(steps)) => Ok(Some(quote::quote! {
            const SCHEMA: ::core::option::Option<&'static ::sqlite::Schema> =
                ::core::option::Option::Some(&::sqlite::Schema::new(#version, #steps));
        })),
        _ => Err(args.error("declare both user_version and migrations")),
    }
}

pub(super) fn models(args: parse::ParseStream<'_>) -> syn::Result<()> {
    if args.is_empty() {
        return Ok(());
    }
    ext::reject(
        args.parse::<proc_macro2::TokenStream>()?,
        "a catalog of SQLite takes models only, its limits stand in `sqlite::Config`",
    )
}

pub(super) fn catalog(groups: &[syn::Type]) -> proc_macro2::TokenStream {
    if groups.is_empty() {
        return proc_macro2::TokenStream::new();
    }
    quote::quote! {
        const SCHEMA: Option<&'static ::sqlite::Schema> = {
            let mut schema = None;
            #(if let Some(next) = <#groups as ::sqlite::Catalog>::SCHEMA {
                assert!(schema.is_none(), "declare the database version on just one model");
                schema = Some(next);
            })*
            schema
        };
    }
}

pub(super) fn calls(attrs: &[syn::Attribute]) -> syn::Result<()> {
    match attrs.first() {
        Some(attr) => ext::reject(
            attr,
            "SQLite takes no `#[read]` and no `#[write]`, it says itself what a statement does",
        ),
        None => Ok(()),
    }
}

pub(crate) fn model(
    name: &str,
    table: &str,
    columns: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    quote::quote! {
        const MODEL: ::core::option::Option<&'static ::sqlite::row::Model> =
            ::core::option::Option::Some(&::sqlite::row::Model {
                name: #name,
                table: #table,
                columns: &[#columns],
            });
    }
}
