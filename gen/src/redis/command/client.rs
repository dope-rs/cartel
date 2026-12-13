use crate::redis::command::Method;
use proc_macro2::TokenStream;
use quote::quote;

pub(super) fn frame(encode: &TokenStream, ty: &TokenStream, reject: TokenStream) -> TokenStream {
    quote! {
        let frame = match port.requests.frame() {
            Ok(frame) => #encode,
            Err(cause) => return #ty::rejected(#reject, cause),
        };
    }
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
    let raw = scope.map(|scope| {
        let change = quote!(crate::port::command::sessions::Conditional::<true>::change);
        (change, scope)
    });
    let (reply, target, reject) = if let Some((change, scope)) = &raw {
        (
            quote!(crate::client::RawResponse),
            quote!(#change(self, !(#scope))),
            quote!(#change(self, false)),
        )
    } else {
        (quote!(Response), quote!(self), quote!(self))
    };
    let frame = frame(&encode, &quote!(Command), reject);
    let body = quote! {
        #check
        let port = self.as_ref();
        #frame
        let deadline = port.deadline;
        Command::new(#target, frame, deadline)
    };
    pooled.extend(quote! {
        #access fn #name(self, #args) -> #reply<'app,'s,'d,Self,#result,ID #ready> { #body }
    });
    if let Some(output) = leased {
        let ty = if raw.is_some() {
            quote!(crate::client::RawTarget<&mut Self>)
        } else {
            quote!(&mut Self)
        };
        output.extend(quote! {
            #access fn #name(&mut self, #args) -> Response<'app,'s,'d,#ty,#result,ID #ready> { #body }
        });
    }
    if let Some(output) = acquired {
        let target = if let Some((change, scope)) = raw {
            quote!(#change(client, !(#scope)))
        } else {
            quote!(client)
        };
        output.extend(quote! {
            #access fn #name(self, #args) -> #reply<'app,'s,'d,Redis<'app,'s,'d,B,ID>,#result,ID> {
                let (client, frame) = self.frame.into_parts();
                Command::new(#target, #encode, self.deadline)
            }
        });
    }
}
