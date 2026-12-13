use crate::{
    backend::{self, Mode},
    dialect::param,
};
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
            version = Some(lit.base10_parse::<NonZeroI32>()?);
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
    let version = version.get();
    Ok(quote! {
        const SCHEMA: ::core::option::Option<&::cartel_sqlite::Schema<'_>> = ::core::option::Option::Some(&const {
            let ::core::option::Option::Some(version) = ::core::num::NonZeroI32::new(#version)
                else { panic!("invalid schema version") };
            match ::cartel_sqlite::Schema::from_zero(version, #ddl) {
                ::core::result::Result::Ok(schema) => schema,
                ::core::result::Result::Err(_) => panic!("invalid schema SQL"),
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
    query: &syn::Ident,
    fun: &syn::ImplItemFn,
    access: &syn::Visibility,
    schema: &TokenStream,
    slot: usize,
    methods: &mut TokenStream,
) -> syn::Result<TokenStream> {
    let method = &fun.sig.ident;
    let vis = &fun.vis;
    let attrs = &fun.attrs;
    let (mode, _) = code.mode;
    let names = &mut code.params.names;
    let call = names.lifetime("__cartel_call_");
    let rows = matches!(mode, Mode::One | Mode::First | Mode::Rows)
        .then(|| names.lifetime("__cartel_rows_"));
    let driver = names.lifetime("__cartel_driver_");
    let source = names.fresh("__CartelSource");
    let depth = names.fresh("__CARTEL_DEPTH_");
    let client = names.fresh("__cartel_client_");
    let arena = rows.as_ref().map(|_rows| names.fresh("__cartel_rows_"));
    let arg = arena
        .as_ref()
        .map(|arena| quote!(#arena: &#rows mut ::cartel_sqlite::row::Arena<'_>,));
    let args = &code.params.args;
    let direct = code
        .params
        .captures
        .iter()
        .copied()
        .eq(0..code.params.inputs.len());
    let binding = (!direct).then(|| code.params.bindings());
    let mut row = code.row;
    if matches!(mode, Mode::Scalar) {
        row = quote!(::core::option::Option<#row>);
    }
    let sql = code.sql;
    let first = code.read_only.then(|| quote!(.read_first()));
    let count = code.params.captures.len();
    let mut params = code.params.inputs;
    let columns = if matches!(mode, Mode::Command) {
        quote!(0)
    } else {
        quote!(<#row as ::cartel_sqlite::row::Decode>::N_COLS)
    };
    let input = param::lifetimes(&mut params, &mut code.params.names);
    let lives = input.iter().chain(&rows);
    let lives = quote!(#(#lives,)*);
    let decls = params.iter().map(|(id, ty)| quote!(#id: #ty));
    let (decl, values) = if let Some(binding) = binding {
        let shape = param::input(params.iter().map(|slot| &slot.1));
        let values = param::input(params.iter().map(|slot| &slot.0));
        let bound = input.as_ref().map(|life| quote!(<#life>));
        let decl = quote! {
            #access struct #query<P = ()>(P);

            impl #bound ::cartel_sqlite::Query<::cartel_sqlite::Statement<#schema, #slot>, #row>
                for #query<#shape>
            {
                fn bindings(&self) -> impl ::cartel_sqlite::Bind {
                    let #args = &self.0;
                    #binding
                }
            }
        };
        (decl, quote!(#query(#values)))
    } else {
        let values = crate::ext::list(params.iter().map(|(id, ty)| match ty {
            syn::Type::Reference(r) if r.mutability.is_some() => quote!(&*#id),
            _ => quote!(#id),
        }));
        (quote!(#access struct #query;), values)
    };
    let (receiver, ret, run) = 'method: {
        let required = matches!(mode, Mode::One | Mode::Value);
        let output = match mode {
            Mode::Cursor => {
                let view = code.params.names.lifetime("__cartel_view_");
                break 'method (
                    quote!(mut),
                    quote!(impl for<#view> ::cartel_sqlite::sql::Cursor<#view, #driver, Error = ::cartel_sqlite::Error, Row = <#row as ::cartel_sqlite::row::Decode>::Borrowed<#view>>),
                    quote!(cursor::<#row, #depth>(#client, #values)),
                );
            }
            Mode::One | Mode::First => quote!(::cartel_sqlite::First<#rows, #row, #required>),
            Mode::Rows => quote!(::cartel_sqlite::Collect<#rows, #row>),
            Mode::All => quote!(::cartel_sqlite::All<#row>),
            Mode::Value | Mode::OptionalValue | Mode::Scalar => {
                quote!(::cartel_sqlite::Value<#row, #required>)
            }
            Mode::Command => quote!(::cartel_sqlite::Command<#row>),
            Mode::Required | Mode::Stream(_) => {
                return Err(syn::Error::new_spanned(
                    method,
                    "SQLite has no required-write or stream result mode",
                ));
            }
        };
        let target = arena.map_or_else(|| quote!(()), |arena| quote!(#arena.reborrow()));
        (
            quote!(),
            quote!(impl ::cartel_sqlite::Fiber<#driver, Output = <#output as ::cartel_sqlite::QueryResult>::Output>),
            quote!(run::<#output, #depth>(#client, #target, #values)),
        )
    };
    methods.extend(quote! {
        #[allow(clippy::too_many_arguments)]
        #(#attrs)*
        #vis fn #method<#call, #driver: #call, #lives #source, const #depth: usize>(
            #client: &#call #receiver #source,
            #arg
            #(#decls,)*
        ) -> #ret
            + use<#call, #driver, #lives #source, #depth>
        where
            #source: ::cartel_sqlite::Source<#driver, #depth, Catalog = #schema>,
        {
            ::cartel_sqlite::Statement::<#schema, #slot>::of()
                . #run
        }
    });
    Ok(quote! {
        #decl
        impl #query {
            pub const ENTRY: ::cartel_sqlite::Entry<'_> =
                ::cartel_sqlite::Entry::new(#sql, #count, #columns)#first;
        }
    })
}
