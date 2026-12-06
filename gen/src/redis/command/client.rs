use proc_macro2::TokenStream;
use quote::quote;

type Method = (
    TokenStream,
    TokenStream,
    TokenStream,
    TokenStream,
    TokenStream,
);

pub(super) fn route(
    scope: Option<&TokenStream>,
    ty: TokenStream,
    receiver: TokenStream,
    pinned: bool,
    result: TokenStream,
    ready: &TokenStream,
) -> (TokenStream, TokenStream) {
    let Some(scope) = scope else {
        return (quote!(Response<'app,'s,'d,#ty,#result,ID #ready>), receiver);
    };
    let target =
        quote!(crate::port::command::sessions::Conditional::<true>::change(#receiver, !(#scope)));
    let output = if pinned {
        quote!(Response<'app,'s,'d,crate::client::RawTarget<#ty>,#result,ID>)
    } else {
        quote!(crate::client::RawResponse<'app,'s,'d,#ty,#result,ID>)
    };
    (output, target)
}

pub(super) fn direct(
    pooled: &mut TokenStream,
    leased: Option<&mut TokenStream>,
    result: &TokenStream,
    methods: &[Method],
    scope: Option<&TokenStream>,
) {
    let rejected = if scope.is_some() {
        quote!(crate::port::command::sessions::Conditional::<true>::change(
            self, false
        ))
    } else {
        quote!(self)
    };
    for (output, receiver, ty, pinned) in [
        Some((pooled, quote!(self), quote!(Self), false)),
        leased.map(|out| (out, quote!(&mut self), quote!(&mut Self), true)),
    ]
    .into_iter()
    .flatten()
    {
        for (name, args, encode, check, ready) in methods {
            let (ret, target) = route(
                scope,
                ty.clone(),
                quote!(self),
                pinned,
                result.clone(),
                ready,
            );
            output.extend(quote! {
                pub fn #name(#receiver,#args) -> #ret {
                    #check
                    let port = self.as_ref();
                    let frame = match port.requests.frame() {
                        Ok(frame) => #encode,
                        Err(cause) => return Command::rejected(#rejected, cause),
                    };
                    let deadline = port.deadline;
                    Command::new(#target,frame,deadline)
                }
            });
        }
    }
}
