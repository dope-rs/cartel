use crate::ext::list;
use crate::redis::{
    command::{
        borrow::Borrow,
        client::{direct, route},
        input::Input,
    },
    layout::{Item, Layout, Scope},
};
use proc_macro2::TokenStream;
use quote::quote;
use std::collections::BTreeSet;
use syn::{punctuated::Punctuated, visit_mut::VisitMut as _};

mod borrow;
mod client;
mod input;

pub(super) fn emit(
    method: syn::TraitItemFn,
    opcode: usize,
    pooled: &mut TokenStream,
    leased: &mut TokenStream,
    acquired: &mut TokenStream,
    calls: &mut TokenStream,
    shared: &mut BTreeSet<Vec<String>>,
) -> syn::Result<()> {
    let mut params = method.sig.inputs.clone();
    let mut borrow = Borrow(false);
    let mut names = Vec::new();
    let mut types = Vec::new();
    let mut by_value = Vec::new();
    for arg in &mut params {
        if let syn::FnArg::Typed(arg) = arg {
            let bytes = bound(&arg.ty, "AsRef").is_some();
            if bytes {
                let ty = &arg.ty;
                arg.ty = syn::parse_quote!(&(#ty + ?Sized));
            }
            borrow.visit_type_mut(&mut arg.ty);
            by_value.push(bytes);
        }
    }
    for arg in &params {
        let syn::FnArg::Typed(arg) = arg else {
            return Err(syn::Error::new_spanned(arg, "expected named payload"));
        };
        let syn::Pat::Ident(pat) = &*arg.pat else {
            return Err(syn::Error::new_spanned(arg, "expected named payload"));
        };
        names.push(&pat.ident);
        types.push(&*arg.ty);
    }
    let name = &method.sig.ident;
    let args = &method.sig.inputs;
    let generics = &method.sig.generics;
    if let [attr] = &*method.attrs
        && attr.path().is_ident("encoder")
    {
        let syn::ReturnType::Type(_, output) = &method.sig.output else {
            return Err(syn::Error::new_spanned(name, "expected a Redis reply type"));
        };
        let mut consts = generics.const_params().map(|param| &param.ident).peekable();
        let explicit = consts.peek().is_some().then(|| quote!(::<#(#consts),*>));
        let encode =
            quote!(crate::request::encode::Encoder::new(frame).#name #explicit(#(#names),*));
        let flags = match &attr.meta {
            syn::Meta::Path(_) => Punctuated::new(),
            _ => {
                attr.parse_args_with(Punctuated::<syn::Ident, syn::Token![,]>::parse_terminated)?
            }
        };
        let mut lease = None;
        let mut reserved = false;
        let mut fixed = false;
        for flag in flags {
            if flag == "leased" {
                lease = Some(&mut *leased);
            } else if flag == "acquired" {
                reserved = true;
            } else if flag == "fixed" {
                fixed = true;
            } else {
                return Err(syn::Error::new_spanned(attr, "invalid encoder target"));
            }
        }
        let scope = (!fixed).then(|| {
            let head = names[0];
            let items = if matches!(types[0], syn::Type::Reference(ty) if matches!(&*ty.elem, syn::Type::Array(_))) {
                quote!(#head.iter().copied())
            } else {
                quote!(::core::iter::once(#head))
            };
            quote!(reusable(#items))
        });
        if reserved {
            let client = quote!(Redis<'app, 's, 'd, B, ID>);
            let (ty, target) = route(
                scope.as_ref(),
                client,
                quote!(client),
                false,
                quote!(#output),
                &TokenStream::new(),
            );
            acquired.extend(quote! {
                pub fn #name #generics(self, #args) -> #ty {
                    let (client, frame) = self.frame.into_parts();
                    Command::new(#target, #encode, self.deadline)
                }
            });
        }
        let raw = (
            quote!(#name #generics),
            quote!(#args),
            encode,
            TokenStream::new(),
            TokenStream::new(),
        );
        direct(pooled, lease, &quote!(#output), &[raw], scope.as_ref());
        return Ok(());
    }
    let layout = Layout::parse(&method, &names)?;
    if matches!(layout.scope, Scope::Any) {
        shared.insert(
            layout
                .words
                .iter()
                .map(|word| word.to_ascii_uppercase())
                .collect(),
        );
    }
    let batch = quote!(crate::request::batch);
    let mut extra = Vec::new();
    let mut literals = 0;
    let mut spread = None;
    let mut parts = Vec::new();
    let mut field = quote!(self.0);
    for (slot, item) in layout.items.iter().enumerate() {
        let word = match item {
            Item::Word(word) | Item::Optional(word, _) => Some(word),
            _ => None,
        };
        let marker = quote!(#batch::Word::<#opcode,#slot>);
        if let Some(word) = word {
            let bytes = wire(word);
            let optional = matches!(item, Item::Optional(..));
            if !optional {
                literals += bytes.len();
            }
            let literal = syn::LitByteStr::new(bytes.as_bytes(), name.span());
            calls.extend(quote! { impl #batch::Literal for #marker { const BYTES: &'static [u8] = #literal; const OPTIONAL: bool = #optional; } });
        }
        match *item {
            Item::Word(_) => parts.push((marker.clone(), marker)),
            Item::Arg(i) | Item::Optional(_, i) => {
                let ident = names[i];
                let ty = types[i];
                let (ty, val) = if let Some((element, width)) = argument_list(ty, generics) {
                    if spread.replace((i, slot, width, quote!(#field.0))).is_some() {
                        return Err(syn::Error::new_spanned(ty, "one Redis argument list"));
                    }
                    (
                        quote!(#batch::Bulks<'input,#element,#width>),
                        quote!(#batch::Bulks(#ident)),
                    )
                } else if let Some(inner) = option(ty) {
                    let width = if word.is_some() { 2usize } else { 1 };
                    extra.push(quote!(usize::from(#field.0.is_some()) * #width));
                    let (ty, value) = scalar(inner, quote!(item));
                    if word.is_some() {
                        (
                            quote!(Option<(#marker,#ty)>),
                            quote!(#ident.map(|item| (#marker,#value))),
                        )
                    } else if value.to_string() == "item" {
                        (quote!(Option<#ty>), quote!(#ident))
                    } else {
                        (quote!(Option<#ty>), quote!(#ident.map(|item| #value)))
                    }
                } else if by_value[i] {
                    (
                        quote!(&'input [u8]),
                        quote!(::core::convert::AsRef::<[u8]>::as_ref(#ident)),
                    )
                } else if let Some(units) = bound(ty, "Into") {
                    (
                        quote!(#batch::Number<::core::num::NonZero<u64>>),
                        quote!(#batch::Number(::core::convert::Into::<#units>::into(#ident).0)),
                    )
                } else {
                    if word.is_some() {
                        return Err(syn::Error::new_spanned(
                            ty,
                            "keyword requires an optional argument",
                        ));
                    }
                    scalar(ty, quote!(#ident))
                };
                parts.push((ty, val));
            }
        }
        field = quote!(#field.1);
    }
    let fixed = layout.words.len() + parts.len() - extra.len() - usize::from(spread.is_some());
    let dynamic = spread.is_some() || !extra.is_empty();
    let mut bytes = if dynamic {
        String::new()
    } else {
        format!("*{fixed}\r\n")
    };
    for word in &layout.words {
        bytes.push_str(&wire(word));
    }
    let prefix = syn::LitByteStr::new(bytes.as_bytes(), name.span());
    let total = literals + bytes.len();
    let base = quote!(#fixed #(+ #extra)*);
    let count = match &spread {
        Some((_, _, width, rows)) => {
            let len = quote!(crate::request::sequence::Spread::rows(&#rows));
            quote!(crate::request::encode::sequence_count::<#width>(#base,#len))
        }
        None if dynamic => quote!(Ok(#base)),
        None => quote!(Ok(())),
    };
    let arity = if dynamic { quote!(usize) } else { quote!(()) };
    let secret = layout.secret;
    let result = match &method.sig.output {
        syn::ReturnType::Type(_, ty) => quote!(#ty),
        syn::ReturnType::Default => quote!(()),
    };
    let kind = match &method.sig.output {
        syn::ReturnType::Type(_, ty) => super::column(ty)?,
        syn::ReturnType::Default => quote!(()),
    };
    let mut borrowed = generics.clone();
    if borrow.0 {
        borrowed.params.insert(0, syn::parse_quote!('input));
    }
    let lt = quote!(#borrowed);
    let iter = if layout.iterator {
        let Some((index, slot, width, _)) = spread else {
            return Err(syn::Error::new_spanned(
                name,
                "iterator requires a trailing argument list",
            ));
        };
        if index + 1 != names.len()
            || slot + 1 != parts.len()
            || !matches!(layout.scope, Scope::Any)
        {
            return Err(syn::Error::new_spanned(
                name,
                "iterator requires a trailing argument list",
            ));
        }
        Some(Input::new(
            &layout.words[0],
            names[index],
            &params,
            &method.sig,
            &parts[..slot],
            width,
            opcode,
        )?)
    } else {
        None
    };
    let stored = list(parts.iter().map(|arg| &arg.0));
    let values = list(parts.iter().map(|arg| &arg.1));
    let call = quote!(#batch::Call<#stored,#opcode>);
    let (bounds, ty) = match &iter {
        Some(input) => (&input.generics, &input.signature),
        None => (&lt, &call),
    };
    let inputs = names.iter().zip(&by_value).map(
        |(arg, owned)| {
            if *owned { quote!(&#arg) } else { quote!(#arg) }
        },
    );
    let encode = quote!(batch::#name(#(#inputs),*).frame(frame));
    let session = match layout.scope {
        Scope::Any => None,
        Scope::Session => Some(quote!(
            crate::port::command::sessions::Change::<_, false>::new(self)
        )),
        Scope::Protocol(index) => {
            let protocol = names[index];
            Some(quote!(
                crate::port::command::sessions::Conditional::<false>::change(
                    self,
                    !matches!(#protocol, None | Some(2))
                )
            ))
        }
    };
    let access = if session.is_some() {
        quote!(pub(crate))
    } else {
        quote!(pub)
    };
    calls.extend(quote! {
        #access mod #name { pub type Output = #kind; }
        impl #bounds #batch::Signature for #ty {
            type Output = #name::Output;
            type Arity = #arity;
            const PREFIX: (&'static [u8],crate::request::encode::Length) = (#prefix,crate::request::encode::Length::known::<#total>());
            const SECRET: bool = #secret;
            fn arity(&self) -> Result<Self::Arity,crate::request::Error> { #count }
        }
        #access fn #name #lt (#params) -> #call { #batch::Call::new(#values) }
    });
    if let Some(target) = session {
        leased.extend(quote! {
            pub fn #name<'lease>(&'lease mut self, #args) -> impl dope::core::executor::task::Fiber<'d, Output = Result<#result, crate::value::reply::Failure<crate::Error<'d,ID>,crate::Bytes<'app,'d>>>> + use<'lease,'app,'s,'d,B,ID> {
                let redis = self.redis();
                let target = #target;
                let frame = match redis.port.requests.frame() {
                    Ok(frame) => #encode,
                    Err(cause) => return Response::<'_,'_,'_,_,#result,ID>::rejected(target, cause),
                };
                Response::<'_,'_,'_,_,#result,ID>::new(target,frame,redis.port.deadline)
            }
        });
        return Ok(());
    }
    calls.extend(quote! { impl #bounds #batch::Eligible for #ty {} });
    let (check, ready) = if layout.empty {
        let Some((index, _, _, _)) = spread else {
            return Err(syn::Error::new_spanned(
                name,
                "empty requires an argument list",
            ));
        };
        let list = names[index];
        (
            quote!(if #list.is_empty() { return Command::empty(self); }),
            quote!(, ()),
        )
    } else {
        (TokenStream::new(), TokenStream::new())
    };
    let mut methods = vec![(quote!(#name #generics), quote!(#args), encode, check, ready)];
    if let Some(input) = iter {
        calls.extend(input.batch);
        methods.push((
            input.name,
            input.args,
            input.encode,
            TokenStream::new(),
            TokenStream::new(),
        ));
    }
    direct(pooled, Some(leased), &result, &methods, None);
    Ok(())
}

fn wire(word: &str) -> String {
    format!("${}\r\n{word}\r\n", word.len())
}

fn bound<'a>(ty: &'a syn::Type, name: &str) -> Option<&'a syn::Type> {
    let syn::Type::ImplTrait(input) = ty else {
        return None;
    };
    let syn::TypeParamBound::Trait(bound) = input.bounds.first()? else {
        return None;
    };
    let segment = bound.path.segments.last()?;
    let syn::PathArguments::AngleBracketed(args) = &segment.arguments else {
        return None;
    };
    match args.args.first()? {
        syn::GenericArgument::Type(ty) if segment.ident == name => Some(ty),
        _ => None,
    }
}

fn scalar(ty: &syn::Type, value: TokenStream) -> (TokenStream, TokenStream) {
    let syn::Type::Path(path) = ty else {
        return (quote!(#ty), value);
    };
    let Some(last) = path.path.segments.last() else {
        return (quote!(#ty), value);
    };
    let numeric = quote!(crate::request::batch::Number);
    match last.ident.to_string().as_str() {
        "u8" | "u32" => (quote!(#numeric<u64>), quote!(#numeric(u64::from(#value)))),
        "u64" | "i64" | "f64" | "NonZero" => (quote!(#numeric<#ty>), quote!(#numeric(#value))),
        "GeoUnit" | "BitOperation" => {
            let keyword = quote!(crate::request::encode::Keyword);
            (quote!(#keyword<#ty>), quote!(#keyword(#value)))
        }
        _ => (quote!(#ty), value),
    }
}

fn option(ty: &syn::Type) -> Option<&syn::Type> {
    let syn::Type::Path(path) = ty else {
        return None;
    };
    let last = path.path.segments.last()?;
    let syn::PathArguments::AngleBracketed(args) = &last.arguments else {
        return None;
    };
    match args.args.first()? {
        syn::GenericArgument::Type(ty) if last.ident == "Option" => Some(ty),
        _ => None,
    }
}

fn argument_list<'a>(
    ty: &'a syn::Type,
    generics: &syn::Generics,
) -> Option<(&'a syn::Type, usize)> {
    let syn::Type::Reference(r) = ty else {
        return None;
    };
    let syn::Type::Slice(slice) = &*r.elem else {
        return None;
    };
    let element = slice.elem.as_ref();
    let width = match element {
        syn::Type::Reference(_) => 1,
        syn::Type::Tuple(pair) => pair.elems.len(),
        syn::Type::Path(path) if generics.type_params().any(|p| path.path.is_ident(&p.ident)) => 1,
        _ => return None,
    };
    Some((element, width))
}
