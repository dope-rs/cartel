use proc_macro2::TokenStream;
use quote::quote;
use std::collections::BTreeSet;
use syn::{GenericArgument, punctuated::Punctuated};

mod command;
mod layout;
mod scope;

pub(super) fn expand(input: syn::File) -> syn::Result<TokenStream> {
    let mut bodies = Default::default();
    let mut shared = BTreeSet::new();
    let mut traits = TokenStream::new();
    let mut opcode = 0;
    for item in input.items {
        let syn::Item::Trait(group) = item else {
            return Err(syn::Error::new_spanned(item, "expected a Redis family"));
        };
        let name = group.ident;
        let mut methods = TokenStream::new();
        let mut family = (name != "Driver").then_some(&mut methods);
        for item in group.items {
            let syn::TraitItem::Fn(method) = item else {
                return Err(syn::Error::new_spanned(item, "expected a Redis command"));
            };
            command::emit(
                &mut bodies,
                family.as_deref_mut(),
                &mut shared,
                method,
                opcode,
            )?;
            opcode += 1;
        }
        if !methods.is_empty() {
            let target = quote!(crate::port::command::Direct<'app, 's, 'd, ID>);
            traits.extend(quote! {
                pub trait #name<'app, 's: 'app, 'd: 's, const ID: u8>: #target { #methods }
                impl<'app, 's: 'app, 'd: 's, const ID: u8, T: #target> #name<'app, 's, 'd, ID> for T {}
            });
        }
    }
    let shared = scope::dispatch(&shared);
    let [pooled, leased, acquired, calls, session, changes] = bodies;
    Ok(quote! {
        pub(crate) fn reusable<'a>(words: impl Iterator<Item = &'a [u8]>) -> bool {
            #shared
        }
        #traits
        pub trait Session<'app, 's: 'app, 'd: 's, const ID: u8> { #session }
        impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Session<'app, 's, 'd, ID> for Connection<'app, 's, 'd, B, ID> { #changes }
        pub mod batch { #calls }
        impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Redis<'app, 's, 'd, B, ID> { #pooled }
        impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Connection<'app, 's, 'd, B, ID> { #leased }
        impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> crate::api::Acquired<'d, o3::mem::Lease<Redis<'app,'s,'d,B,ID>,o3::mem::lease::Open>> { #acquired }
    })
}

fn column(ty: &syn::Type) -> syn::Result<TokenStream> {
    let syn::Type::Path(path) = ty else {
        return Err(syn::Error::new_spanned(ty, "unknown Redis result"));
    };
    let Some(part) = path.path.segments.last() else {
        return Err(syn::Error::new_spanned(ty, "expected a Redis result"));
    };
    let arg = match &part.arguments {
        syn::PathArguments::AngleBracketed(args) => args.args.last(),
        _ => None,
    };
    let frame = quote!(crate::protocol::parser::frame);
    Ok(match (part.ident.to_string().as_str(), arg) {
        ("Option", Some(GenericArgument::Type(item))) => {
            let item = column(item)?;
            quote!(Option<#item>)
        }
        ("Bytes", _) => quote!(#frame::rows::Bulk),
        ("Coordinates" | "Scan", _) => {
            let ident = &part.ident;
            quote!(#frame::rows::#ident)
        }
        ("Text", Some(GenericArgument::Const(ok))) => quote!(#frame::rows::Text<#ok>),
        ("Response", _) => quote!(#frame::rows::Raw),
        ("Groups", Some(GenericArgument::Type(syn::Type::Path(path))))
            if path.path.is_ident("Scored") =>
        {
            quote!(#frame::rows::Scored)
        }
        ("Groups", Some(GenericArgument::Type(syn::Type::Path(path))))
            if path.path.is_ident("Maybe") =>
        {
            quote!(#frame::Maybe)
        }
        ("Groups", Some(GenericArgument::Const(width))) => quote!(#frame::Bulk<#width>),
        _ => quote!(#ty),
    })
}

pub(super) fn transaction(tokens: proc_macro2::TokenStream) -> syn::Result<TokenStream> {
    use syn::parse::Parser as _;
    let frame = quote!(::cartel_redis::protocol::parser::frame);
    let batch = quote!(::cartel_redis::request::batch);
    let commands = quote!(::cartel_redis::client::ops::batch);
    let function = syn::parse2::<syn::ItemFn>(tokens.clone()).ok();
    let inline;
    let (target, args) = match &function {
        Some(fun) => {
            crate::backend::Query::validate(&fun.sig, &fun.attrs)?;
            if !matches!(fun.sig.output, syn::ReturnType::Default) || fun.sig.receiver().is_some() {
                return Err(syn::Error::new_spanned(
                    &fun.sig,
                    "declare an ordinary batch function",
                ));
            }
            let [syn::Stmt::Expr(syn::Expr::Tuple(tuple), None)] = fun.block.stmts.as_slice()
            else {
                return Err(syn::Error::new_spanned(
                    &fun.block,
                    "a batch function returns a tuple of commands",
                ));
            };
            (None, tuple.elems.pairs())
        }
        None => {
            inline = Punctuated::<syn::Expr, syn::Token![,]>::parse_terminated.parse2(tokens)?;
            let mut args = inline.pairs();
            let head = args.next().ok_or_else(|| {
                syn::Error::new(proc_macro2::Span::call_site(), "expected a Redis client")
            })?;
            (Some(head.into_value()), args)
        }
    };
    let mut calls = Vec::new();
    let mut outputs = Vec::new();
    let mut errors = TokenStream::new();
    for arg in args {
        let expr = arg.into_value();
        let (func, args) = match expr {
            syn::Expr::Call(call) => (&*call.func, Some(&call.args)),
            syn::Expr::Path(_) => {
                errors.extend(
                    syn::Error::new_spanned(expr, "call the named Redis command")
                        .into_compile_error(),
                );
                (expr, None)
            }
            _ => {
                return Err(syn::Error::new_spanned(
                    expr,
                    "expected a named Redis command",
                ));
            }
        };
        let Some(name) = crate::ext::expr_ident(func) else {
            return Err(syn::Error::new_spanned(
                func,
                "expected a declared Redis command",
            ));
        };
        calls.push(quote!(#commands::#name(#args)));
        outputs.push(quote!(#commands::#name::Output));
    }
    let count = calls.len();
    let shape = crate::ext::list(outputs.iter());
    let calls = crate::ext::list(calls.iter());
    let columns: Vec<_> = (0..count)
        .map(|i| quote::format_ident!("value_{i}"))
        .collect();
    let values = (count != 0).then(|| quote!((#(#columns,)*)));
    let fields = quote! {
        #errors
        pub struct Fields;
        impl #frame::rows::Rows<#shape> for Fields {
            type Values<'a, 's: 'a, 'd: 's> = (#(
                ::core::result::Result<<#outputs as #frame::rows::Column>::Value<'a,'s,'d>,
                    ::cartel_redis::value::reply::Failure<::core::convert::Infallible, &'a [u8]>>,
            )*);
            fn read<'a, 's: 'a, 'd: 's>(fields: #frame::rows::Projection<'_,'a,'s,'d,#shape>) -> Self::Values<'a,'s,'d> {
                #(let (#columns, fields) = fields.field();)*
                let _ = &fields;
                #values
            }
        }
    };
    if let Some(fun) = function {
        let syn::ItemFn {
            attrs,
            vis,
            mut sig,
            ..
        } = fun;
        let name = &sig.ident;
        sig.output = syn::parse_quote!(-> #batch::Plan<impl #batch::Program<Shape = #shape>, #name::Fields, #count>);
        return Ok(quote! {
            #[doc(hidden)] #vis mod #name { #fields }
            #(#attrs)* #vis #sig { #batch::Plan::new(#calls) }
        });
    }
    Ok(quote! {{
        #fields
        (#target).transaction(#batch::Plan::<_, Fields, #count>::new(#calls))
    }})
}
