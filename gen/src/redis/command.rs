use syn::parse;

pub(super) fn emit(
    input: parse::ParseStream<'_>,
    calls: &mut proc_macro2::TokenStream,
    handle: &mut proc_macro2::TokenStream,
    held: &mut proc_macro2::TokenStream,
) -> syn::Result<()> {
    use crate::redis::layout::Layout;
    use syn::{Attribute, ReturnType, Signature, Token, Visibility};
    let mut entries = None;
    let mut stays = false;
    let mut is_sent = false;
    let mut is_text = false;
    for attr in input.call(Attribute::parse_outer)? {
        if attr.path().is_ident("held") {
            stays = true;
        } else if attr.path().is_ident("sent") {
            is_sent = true;
        } else if attr.path().is_ident("script") {
            is_text = true;
        } else if attr.path().is_ident("command") && entries.is_none() {
            use syn::{Expr, punctuated::Punctuated};
            entries = Some(attr.parse_args_with(Punctuated::<Expr, Token![,]>::parse_terminated)?);
        } else {
            use crate::ext::reject;
            return reject(attr, "expected a Redis command");
        }
    }
    let vis: Visibility = input.parse()?;
    let sig: Signature = input.parse()?;
    input.parse::<Token![;]>()?;
    let name = &sig.ident;
    let inputs = &sig.inputs;
    let generics = &sig.generics;
    let reply = match &sig.output {
        ReturnType::Type(_, ty) => quote::quote!(#ty),
        ReturnType::Default => quote::quote!(()),
    };
    let mut layout = Layout::new(&sig)?;
    let args = layout.params.iter().map(|(id, _ty)| id);
    let send = if is_text {
        quote::quote!(self.ask(ask::Eval::new(#(#args),*)))
    } else if stays {
        quote::quote!(self.ask(#name(#(#args),*).0))
    } else {
        quote::quote!(self.ask(#name(#(#args),*)))
    };
    let op = if !is_sent
        && let Some((list, _)) = layout.params.iter().find(|(_id, ty)| {
            use crate::ext::referent;
            use syn::Type;
            matches!(referent(ty), Type::Slice(_))
        }) {
        let empty = if generics.params.is_empty() {
            quote::quote!(Ok(<#reply>::default()))
        } else {
            quote::quote!(crate::Command::<(), #reply>::read(b"*0\r\n"))
        };
        quote::quote! {
            if #list.is_empty() {
                ask::Once::<_, #reply>::Told(Some(#empty))
            } else {
                ask::Once::Asks(#send)
            }
        }
    } else {
        send
    };
    let method = quote::quote! {
        pub fn #name #generics(&self, #inputs) -> impl dope_fiber::Op<Output = Result<#reply, crate::Error>> {
            #op
        }
    };
    let vis = if matches!(vis, Visibility::Inherited) {
        if !stays {
            handle.extend(method.clone());
        }
        held.extend(method);
        quote::quote!(pub)
    } else {
        quote::quote!(#vis)
    };
    if let Some(entries) = entries {
        for entry in &entries {
            layout.push(entry)?;
        }
    } else {
        use crate::ext;
        for word in ext::name(name).trim_end_matches('_').split('_') {
            layout.literal(&word.to_ascii_uppercase());
        }
    }
    let (first, names, words) = layout.finish(name)?;
    let act = quote::quote!(const { ask::Act::typed(#first, &[#(#names),*], #stays) });
    let mut kind = quote::quote!(crate::Command);
    let mut call = quote::quote!(crate::Command::new(#words, #act));
    if stays {
        kind = quote::quote!(Held);
        call = quote::quote!(Held(#call));
    }
    calls.extend(quote::quote! {
        #vis fn #name #generics(#inputs) -> #kind<impl words::Sequence, #reply> { #call }
    });
    Ok(())
}
