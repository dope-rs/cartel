use crate::ext;
use syn::parse;

pub(crate) fn most(args: parse::ParseStream<'_>) -> syn::Result<Option<proc_macro2::TokenStream>> {
    use syn::{Expr, Token};
    if args.is_empty() {
        return Ok(None);
    }
    let key = args.parse::<syn::Ident>()?;
    if key != "most" {
        return ext::reject(key, "expected most = the largest answer in bytes");
    }
    args.parse::<Token![=]>()?;
    let bytes = args.parse::<Expr>()?;
    args.parse::<Option<Token![,]>>()?;
    Ok(Some(quote::quote!(const MOST: u32 = #bytes;)))
}

pub(super) fn catalog(
    groups: &[syn::Type],
    most: Option<proc_macro2::TokenStream>,
) -> proc_macro2::TokenStream {
    let most = most.unwrap_or_else(|| {
        quote::quote! {
            const MOST: u32 = {
                let mut most = 0;
                #(if <#groups as ::pg::Catalog>::MOST > most {
                    most = <#groups as ::pg::Catalog>::MOST;
                })*
                most
            };
        }
    });
    let read = match groups.split_first() {
        Some((first, others)) => {
            let others = others.iter().rev();
            quote::quote! {
                fn read(index: usize, count: u64, rows: &[u8]) -> ::core::result::Result<(), ::pg::Error> {
                    #(let first = <Self as ::pg::Holds<#others>>::FIRST;
                    if index >= first {
                        return <#others as ::pg::Catalog>::read(index - first, count, rows);
                    })*
                    <#first as ::pg::Catalog>::read(index, count, rows)
                }
            }
        }
        None => quote::quote! {
            fn read(_: usize, _: u64, _: &[u8]) -> ::core::result::Result<(), ::pg::Error> {
                ::core::result::Result::Ok(())
            }
        },
    };
    quote::quote!(#most #read)
}

pub(super) fn read(last: &syn::Path, others: &[syn::Path]) -> proc_macro2::TokenStream {
    let index = 0..others.len();
    quote::quote! {
        fn read(index: usize, count: u64, rows: &[u8]) -> ::core::result::Result<(), ::pg::Error> {
            match index {
                #(#index => ::pg::Stmt::read::<#others>(count, rows),)*
                _ => ::pg::Stmt::read::<#last>(count, rows),
            }
        }
    }
}

pub(super) fn calls(
    attrs: Vec<syn::Attribute>,
    raw: bool,
) -> syn::Result<Option<proc_macro2::TokenStream>> {
    let mut calls = None;
    for attr in attrs {
        if !raw || calls.is_some() {
            return ext::reject(
                attr,
                "`#[read]` or `#[write]` says of a SELECT in SQL what your own function does in it",
            );
        }
        calls = Some(if attr.path().is_ident("read") {
            quote::quote!(::pg::Calls::Read)
        } else {
            quote::quote!(::pg::Calls::Write)
        });
    }
    Ok(calls)
}

fn unread(ty: &syn::Type) -> proc_macro2::TokenStream {
    use crate::ext::inner;
    use syn::parse_quote;
    let is_text = |ty: &syn::Type| *ty == parse_quote!(String);
    if let Some(own) = inner(ty, "Option") {
        let own = unread(own);
        quote::quote!(::core::option::Option<#own>)
    } else if is_text(ty) {
        quote::quote!(::pg::row::Unread)
    } else if inner(ty, "Jsonb").is_some_and(is_text) {
        quote::quote!(::pg::Jsonb<::pg::row::Unread>)
    } else {
        quote::quote!(<#ty as ::pg::row::Read>::Lent)
    }
}

pub(crate) fn lent(
    (vis, name, seen): (&syn::Visibility, &syn::Ident, &syn::Ident),
    types: &[&syn::Type],
    (marks, pattern): (&[syn::Ident], &proc_macro2::TokenStream),
) -> proc_macro2::TokenStream {
    use crate::rows::tree;
    let lents = types.iter().map(|ty| unread(ty)).collect::<Vec<_>>();
    let pairs = lents.iter().map(|ty| (ty.clone(), quote::quote!()));
    let (tuple, _) = tree(pairs.collect());
    let bytes = quote::quote!(::pg::o3::data::bytes::write);
    let part = quote::quote!(::pg::row::Part<#bytes::Jury>);
    let result = quote::quote!(::core::result::Result);
    quote::quote! {
        #vis struct #seen<'l>(<#tuple as #part>::View<'l>);
        impl #part for #name {
            type View<'l> = #seen<'l>;
            const COLUMNS: ::pg::sql::Column<::pg::row::Leaf> = <#tuple as #part>::COLUMNS;
            const LEAST: usize = <#tuple as #part>::LEAST;
            #[inline(always)]
            fn read<'r, 'l: 'r, const SURE: bool>(
                fields: ::pg::row::Fields<'l>,
                jury: &'r #bytes::Jury,
                after: usize,
            ) -> #result<(#seen<'r>, ::pg::row::Fields<'l>), (usize, ::pg::value::Cause)> {
                let (parts, rest) = <#tuple as #part>::read::<SURE>(fields, jury, after)?;
                #result::Ok((#seen(parts), rest))
            }
        }
        impl<'s, 'l> #bytes::Record for &'s #seen<'l> {
            type Shape = #name;
            type Fields = (#(&'s <#lents as #part>::View<'l>,)*);
            fn fields(self) -> Self::Fields {
                let #seen(#pattern) = self;
                (#(#marks,)*)
            }
        }
    }
}
