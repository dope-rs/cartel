use crate::ext::list;
use crate::redis::command::Method;
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{Ident, PatType, Signature};

pub(super) struct Input {
    pub generics: TokenStream,
    pub signature: TokenStream,
    pub method: Method,
    pub batch: TokenStream,
}

impl Input {
    pub(super) fn new(
        verb: &str,
        tail: &Ident,
        params: &[PatType],
        sig: &Signature,
        prefix: &[(TokenStream, TokenStream)],
        width: usize,
        opcode: usize,
    ) -> syn::Result<Self> {
        let spread = quote!(crate::request::sequence);
        let call = quote!(crate::request::batch::Call);
        let ident = syn::parse_str::<Ident>(&format!("{}_iter", verb.to_ascii_lowercase()))
            .unwrap_or_else(|_error| format_ident!("{}_iter", sig.ident));
        let lt = (!prefix.is_empty()).then(|| quote!('input,));
        let types = prefix.iter().map(|arg| &arg.0);
        let values = prefix.iter().map(|arg| &arg.1);
        let rows = quote!(#spread::Items<Rows, #width>);
        let shape = list(types.clone().chain([&rows]));
        let bytes = quote!(AsRef<[u8]>);
        let (elements, row, input, convert) = match width {
            1 => (
                quote!(K: #bytes),
                quote!([K; 1]),
                quote!(Item = K),
                quote!(|item| [item]),
            ),
            2 => (
                quote!(K: #bytes, V: #bytes),
                quote!((K, V)),
                quote!(Item: Into<(K, V)>),
                quote!(Into::<(K, V)>::into),
            ),
            _ => {
                return Err(syn::Error::new_spanned(
                    tail,
                    "expected individual arguments or pairs",
                ));
            }
        };
        let count = quote!(count: ::core::num::NonZero<usize>);
        let items = quote!(#tail: impl Clone + Iterator<#input>);
        let stored = list(
            types.chain([&quote!(#spread::Items<impl Clone + Iterator<Item = #row>, #width>)]),
        );
        let sequence = quote!(#spread::Items::new(count, #tail.map(#convert)));
        let members = list(values.clone().chain([&sequence]));
        let args = sig.inputs.iter().take(params.len());
        let original = &sig.ident;
        let batch = quote! {
            pub mod #ident { pub use super::#original::Output; }
            pub fn #ident<#lt #elements>(#(#params,)* #count, #items)
                -> #call<#stored, #opcode> {
                #call::new(#members)
            }
        };
        Ok(Self {
            generics: quote!(<#lt Rows>),
            signature: quote!(#call<#shape, #opcode>),
            method: (
                quote!(#ident<#elements>),
                quote!(#(#args,)* #count, #items),
                quote!(batch::#ident(#(#values,)* count, #tail).frame(frame)),
            ),
            batch,
        })
    }
}
