use crate::redis::command::Method;
use proc_macro2::TokenStream;
use quote::quote;

enum Receiver {
    Pooled,
    Leased,
    Acquired,
}

pub(super) fn direct(
    (pooled, leased, acquired): (
        &mut TokenStream,
        Option<&mut TokenStream>,
        Option<&mut TokenStream>,
    ),
    family: Option<&mut TokenStream>,
    (name, args, encode): Method,
    result: &TokenStream,
    scope: Option<&TokenStream>,
    empty: Option<&syn::Ident>,
) {
    let (pooled, leased, access) = match family {
        Some(methods) => (methods, None, None),
        None => (pooled, leased, Some(quote!(pub))),
    };
    let check = empty.map(|list| quote!(if #list.is_empty() { return Command::empty(self); }));
    let ready = empty.is_some().then(|| quote!(, ()));
    let mode = quote!(crate::port::command::sessions::Conditional::<true>);
    let rejected = if scope.is_some() {
        quote!(#mode::change(self, false))
    } else {
        quote!(self)
    };
    for (receiver, output) in [
        (Receiver::Pooled, Some(pooled)),
        (Receiver::Leased, leased),
        (Receiver::Acquired, acquired),
    ] {
        let Some(output) = output else { continue };
        let (binding, ty, owner) = match receiver {
            Receiver::Pooled => (quote!(self), quote!(Self), quote!(self)),
            Receiver::Leased => (quote!(&mut self), quote!(&mut Self), quote!(self)),
            Receiver::Acquired => (
                quote!(self),
                quote!(Redis<'app, 's, 'd, B, ID>),
                quote!(client),
            ),
        };
        let (ret, target) = if let Some(scope) = scope {
            let ret = if matches!(receiver, Receiver::Leased) {
                quote!(Response<'app,'s,'d,crate::client::RawTarget<#ty>,#result,ID>)
            } else {
                quote!(crate::client::RawResponse<'app,'s,'d,#ty,#result,ID>)
            };
            (ret, quote!(#mode::change(#owner, !(#scope))))
        } else {
            (quote!(Response<'app,'s,'d,#ty,#result,ID #ready>), owner)
        };
        let body = match receiver {
            Receiver::Acquired => quote! {
                let (client, frame) = self.frame.into_parts();
                Command::new(#target, #encode, self.deadline)
            },
            Receiver::Pooled | Receiver::Leased => quote! {
                #check
                let port = self.as_ref();
                let frame = match port.requests.frame() {
                    Ok(frame) => #encode,
                    Err(cause) => return Command::rejected(#rejected, cause),
                };
                let deadline = port.deadline;
                Command::new(#target, frame, deadline)
            },
        };
        output.extend(quote! { #access fn #name(#binding, #args) -> #ret { #body } });
    }
}
