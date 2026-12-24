use syn::parse;

mod command;
mod layout;
pub(super) mod shape;

pub(super) fn batches() -> proc_macro2::TokenStream {
    let mut items = proc_macro2::TokenStream::new();
    let mut words = Vec::with_capacity(12);
    let mut types = Vec::with_capacity(12);
    for n in 1..=12u32 {
        use quote::format_ident;
        use syn::Index;
        words.push(format_ident!("W{n}"));
        types.push(format_ident!("T{n}"));
        let at = (0..n as usize).map(Index::from).collect::<Vec<_>>();
        items.extend(quote::quote! {
            impl<#(#words, #types),*> ask::Sealed for (#(command::Command<#words, #types>,)*) {}
            impl<#(#words: words::Sequence, #types: crate::Shape),*> Batch
                for (#(command::Command<#words, #types>,)*) {
                type Own = (#(#types,)*);
                fn count(&self) -> u32 { #n }
                fn is_kept(&self) -> bool { false #(|| self.#at.is_kept())* }
                fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
                    #(self.#at.admit::<true>(out)?;)*
                    Ok(())
                }
                fn read(reply: &mut wire::Reply<'_>) -> Result<Self::Own, crate::Error> {
                    exec(reply)?;
                    Ok((#(#types::read(reply)?,)*))
                }
            }
        });
    }
    items
}

pub(super) fn expand(input: parse::ParseStream<'_>) -> syn::Result<proc_macro2::TokenStream> {
    let mut calls = proc_macro2::TokenStream::new();
    let mut handle = proc_macro2::TokenStream::new();
    let mut held = proc_macro2::TokenStream::new();
    while !input.is_empty() {
        use crate::redis::command::emit;
        emit(input, &mut calls, &mut handle, &mut held)?;
    }
    Ok(quote::quote! {
        #calls
        impl crate::Database {
            #handle
        }
        impl crate::Connection {
            #held
        }
    })
}
