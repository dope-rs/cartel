use crate::{backend, database::compiler::scope, ext};
use std::borrow;

mod bindings;
mod compiler;
mod fields;
mod row;
mod scalar;
mod sql;
pub(crate) mod table;

type Named<'a> = (borrow::Cow<'a, str>, &'a syn::Ident, &'a scope::Scope<'a>);

fn is_plain(generics: &syn::Generics) -> bool {
    generics.params.is_empty() && generics.where_clause.is_none()
}

pub(crate) fn catalog(
    dialect: backend::Dialect,
    args: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> syn::Result<proc_macro2::TokenStream> {
    use syn::{
        ItemStruct,
        parse::{ParseStream, Parser as _},
    };
    let item: ItemStruct = syn::parse(input)?;
    let (groups, own) = (|args: ParseStream<'_>| {
        use syn::Token;
        let mut groups = Vec::new();
        while !args.is_empty() && !args.peek2(Token![=]) {
            groups.push(args.parse::<syn::Type>()?);
            if !args.is_empty() {
                args.parse::<Token![,]>()?;
            }
        }
        Ok((groups, dialect.own(args)?))
    })
    .parse(args)?;
    if !is_plain(&item.generics) {
        return ext::reject(item, "a catalog is a concrete type");
    }
    let name = &item.ident;
    let mut entries = proc_macro2::TokenStream::new();
    let mut holds = proc_macro2::TokenStream::new();
    let mut first = quote::quote!(0);
    for group in &groups {
        use quote::quote_spanned;
        use syn::spanned::Spanned as _;
        let list = quote_spanned!(group.span()=> match <#group as #dialect::Catalog>::LISTS {
            [list] => *list,
            _ => panic!("name the models themselves, a catalog in a catalog is not read"),
        });
        entries.extend(quote::quote!(#list,));
        holds.extend(quote::quote! {
            impl #dialect::Holds<#group> for #name { const FIRST: usize = #first; }
        });
        first = quote::quote!(<Self as #dialect::Holds<#group>>::FIRST + {
            let list: &[#dialect::Stmt] = #list;
            list.len()
        });
    }
    let own = dialect.catalog(&groups, own);
    Ok(quote::quote! {
        #item
        #holds
        impl #dialect::Catalog for #name {
            const LISTS: &'static [&'static [#dialect::Stmt]] = &[#entries];
            #own
        }
        const _: () = {
            let _ = <#name as #dialect::Catalog>::LISTS;
        };
    })
}

pub(crate) fn expand(
    dialect: backend::Dialect,
    input: proc_macro::TokenStream,
    own: Option<proc_macro2::TokenStream>,
) -> syn::Result<proc_macro2::TokenStream> {
    use std::mem::take;
    use syn::ItemImpl;
    let mut item: ItemImpl = syn::parse(input)?;
    let syn::Type::Path(path) = item.self_ty.as_ref() else {
        return ext::reject(&item.self_ty, "expected a concrete model");
    };
    if item.trait_.is_some() || !is_plain(&item.generics) {
        return ext::reject(item, "queries require a concrete inherent impl");
    }
    let id = path.path.require_ident()?;
    let scope = module(id)?;
    let mut entries = proc_macro2::TokenStream::new();
    let mut decls = Vec::new();
    let stem = ext::name(id);
    let mut emitted = Vec::new();
    let mut methods = proc_macro2::TokenStream::new();
    for member in take(&mut item.items) {
        use crate::database::compiler::Compiler;
        use std::mem::replace;
        use syn::{ImplItem, Path, Visibility, parse_quote};
        let ImplItem::Fn(mut fun) = member else {
            item.items.push(member);
            continue;
        };
        let method = ext::name(&fun.sig.ident);
        let marker = marker(&method, fun.sig.ident.span())?;
        let path: Path = parse_quote!(#scope::#marker);
        let vis = replace(&mut fun.vis, Visibility::Inherited);
        let mut proof = proc_macro2::TokenStream::new();
        let code = match Compiler::compile(dialect, &mut fun, &mut proof, id, &path) {
            Ok(code) => code,
            Err(error) => {
                decls.push(quote::quote!(const _:()={#proof};));
                decls.push(error.into_compile_error());
                continue;
            }
        };
        let target = (&path, &fun, &vis);
        let stmt = format!("{stem}.{method}");
        let access = match &vis {
            Visibility::Inherited => quote::quote!(pub(super)),
            _ => quote::quote!(#vis),
        };
        entries.extend(quote::quote!(#access struct #marker;));
        let params = code
            .params
            .finish(dialect, target, &mut methods, &mut proof)?;
        let sql = code.sql;
        let result = code.result;
        let calls = code.calls;
        let index = emitted.len();
        decls.push(quote::quote! {
            impl #dialect::Query for #path {
                type Model = #id;
                #calls
                #params
                type Answer = #result;
                const INDEX: usize = #index;
                const NAME: &'static str = #stmt;
                const SQL: &'static str = #sql;
            }
            const _: () = { let _ = <#path as #dialect::Query>::SQL; #proof };
        });
        emitted.push(path);
    }
    let module = quote::quote!(pub mod #scope { #entries });
    let Some((last, others)) = emitted.split_last() else {
        if !decls.is_empty() {
            return Ok(quote::quote!(#item #module #(#decls)*));
        }
        return ext::reject(id, "expected a query");
    };
    let read = dialect.read(last, others);
    let api = quote::quote! {
        impl #id { #methods }
        impl #dialect::Catalog for #id {
            const LISTS: &'static [&'static [#dialect::Stmt]] = &[&[#(#dialect::Stmt::of::<#emitted>()),*]];
            #own
            #read
        }
        impl #dialect::Holds<#id> for #id { const FIRST: usize = 0; }
    };
    Ok(quote::quote!(#item #module #(#decls)* #api))
}

fn symbol(name: &str, span: proc_macro2::Span) -> syn::Result<syn::Ident> {
    use syn::{Error, parse_str};
    let mut id = match parse_str::<syn::Ident>(name) {
        Ok(id) => id,
        Err(error) => return Err(Error::new(span, error)),
    };
    id.set_span(span);
    Ok(id)
}

fn module(id: &syn::Ident) -> syn::Result<syn::Ident> {
    use crate::database::table::snake;
    symbol(&format!("r#{}", snake(&ext::name(id))), id.span())
}

fn marker(method: &str, span: proc_macro2::Span) -> syn::Result<syn::Ident> {
    let mut name = String::new();
    for word in method.split('_') {
        let mut letters = word.chars();
        if let Some(first) = letters.next() {
            name.extend(first.to_uppercase());
            name.extend(letters);
        }
    }
    symbol(&name, span)
}
