use crate::ext::{list, type_arg};
use crate::redis::{
    command::{borrow::Borrow, client::direct, input::Input},
    layout::{Item, Layout, Scope},
};
use proc_macro2::TokenStream;
use quote::quote;
use std::{collections::BTreeSet, iter::repeat_n};
use syn::{punctuated::Punctuated, visit_mut::VisitMut as _};

mod borrow;
mod client;
mod input;

type Method = (TokenStream, TokenStream, TokenStream);

pub(super) fn emit(
    [pooled, leased, acquired, calls]: &mut [Vec<TokenStream>; 4],
    shared: &mut BTreeSet<Vec<String>>,
    method: syn::TraitItemFn,
    opcode: usize,
) -> syn::Result<()> {
    let name = &method.sig.ident;
    let args = &method.sig.inputs;
    let generics = &method.sig.generics;
    let (names, declared): (Vec<_>, Vec<_>) = args
        .iter()
        .map(|arg| match arg {
            syn::FnArg::Typed(arg) if let syn::Pat::Ident(pat) = &*arg.pat => Ok((&pat.ident, arg)),
            _ => Err(syn::Error::new_spanned(arg, "expected named payload")),
        })
        .collect::<syn::Result<_>>()?;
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
        let mut lease = None;
        let mut reserved = None;
        let mut fixed = false;
        if !matches!(attr.meta, syn::Meta::Path(_)) {
            let flags = Punctuated::<syn::Ident, syn::Token![,]>::parse_terminated;
            for flag in attr.parse_args_with(flags)? {
                if flag == "leased" {
                    lease = Some(&mut *leased);
                } else if flag == "acquired" {
                    reserved = Some(&mut *acquired);
                } else if flag == "fixed" {
                    fixed = true;
                } else {
                    return Err(syn::Error::new_spanned(attr, "invalid encoder target"));
                }
            }
        }
        let scope = if fixed {
            None
        } else {
            let Some((head, first)) = names.first().zip(declared.first()) else {
                return Err(syn::Error::new_spanned(name, "expected a command argument"));
            };
            let items = if matches!(&*first.ty, syn::Type::Reference(ty) if matches!(&*ty.elem, syn::Type::Array(_)))
            {
                quote!(#head.iter().copied())
            } else {
                quote!(::core::iter::once(#head))
            };
            Some(quote!(reusable(#items)))
        };
        direct(
            (pooled, lease, reserved),
            (quote!(#name #generics), quote!(#args), encode),
            &quote!(#output),
            scope.as_ref(),
            None,
        );
        return Ok(());
    }
    let mut layout = Layout::parse(&method, &names)?;
    let mut borrow = Borrow(false);
    let (params, by_value): (Vec<_>, Vec<_>) = declared
        .into_iter()
        .cloned()
        .map(|mut arg| {
            let bytes = bound(&arg.ty, "AsRef").is_some();
            if bytes {
                let ty = &arg.ty;
                arg.ty = syn::parse_quote!(&(#ty + ?Sized));
            }
            borrow.visit_type_mut(&mut arg.ty);
            (arg, bytes)
        })
        .unzip();
    let batch = quote!(crate::request::batch);
    let mut extra = Vec::new();
    let mut literals = Vec::new();
    let mut path = quote!(crate::request::encode::Exact);
    let checked = quote!(crate::request::encode::Checked);
    let mut spread = None;
    let mut iter = None;
    let count = names.len().max(layout.items.len());
    let mut parts = Vec::with_capacity(count);
    for slot in 0..count {
        let (i, marker) = match layout.items.get(slot) {
            None => (slot, None),
            Some(Item::Arg(i)) => (*i, None),
            Some(Item::Word(word, arg)) => {
                let bytes = wire(word);
                let optional = arg.is_some();
                let marker = quote!(#batch::Word::<#opcode,#slot>);
                let literal = syn::LitByteStr::new(bytes.as_bytes(), name.span());
                calls.push(quote! { impl #batch::Literal for #marker { const BYTES: &'static [u8] = #literal; const OPTIONAL: bool = #optional; } });
                let Some(i) = arg else {
                    literals.push(marker.clone());
                    parts.push((marker.clone(), marker));
                    continue;
                };
                (*i, Some(marker))
            }
        };
        let ident = names[i];
        let ty = &*params[i].ty;
        let part = if let syn::Type::Path(path) = ty
            && let Some(inner) = type_arg::<false>(&path.path, "Option")
        {
            let field = field(slot);
            let width = if marker.is_some() { 2usize } else { 1 };
            extra.push((field, width));
            let item = quote!(item);
            match (marker, scalar(inner, &item)) {
                (Some(marker), cast) => {
                    let (ty, value) = cast.unwrap_or_else(|| (quote!(#inner), item));
                    (
                        quote!(Option<(#marker,#ty)>),
                        quote!(#ident.map(|item| (#marker,#value))),
                    )
                }
                (None, Some((ty, value))) => {
                    (quote!(Option<#ty>), quote!(#ident.map(|item| #value)))
                }
                (None, None) => (quote!(Option<#inner>), quote!(#ident)),
            }
        } else if marker.is_some() {
            return Err(syn::Error::new_spanned(
                ty,
                "keyword requires an optional argument",
            ));
        } else if let Some((element, width)) = argument_list(ty, generics) {
            if spread.replace((ident, width, field(slot))).is_some() {
                return Err(syn::Error::new_spanned(ty, "one Redis argument list"));
            }
            if layout.iterator
                && i + 1 == names.len()
                && slot + 1 == count
                && matches!(layout.scope, Scope::Any)
            {
                iter = Some(Input::new(
                    &layout.words[0],
                    ident,
                    &params[..i],
                    &method.sig,
                    &parts,
                    width,
                    opcode,
                )?);
            }
            let exact = is_bytes(element)
                || matches!(element, syn::Type::Tuple(pair) if pair.elems.len() == 2 && pair.elems.iter().all(is_bytes));
            if !exact {
                path = checked.clone();
            }
            (
                quote!(#batch::Bulks<'input,#element,#width,#exact>),
                quote!(#batch::Bulks(#ident)),
            )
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
            let value = quote!(#ident);
            scalar(ty, &value).unwrap_or_else(|| (quote!(#ty), value))
        };
        parts.push(part);
    }
    let fixed = layout.words.len() + parts.len() - extra.len() - usize::from(spread.is_some());
    let words: String = layout.words.iter().map(|word| wire(word)).collect();
    let lit = |bytes: &str| syn::LitByteStr::new(bytes.as_bytes(), name.span());
    let length = quote!(crate::request::encode::Length);
    let writer = quote!(crate::request::encode::Writer);
    let target = quote!(crate::request::encode::Target);
    let unit = quote!(());
    let secret = layout.secret;
    let stride = if extra.iter().any(|(_field, width)| *width == 1) {
        1
    } else {
        2
    };
    let fields = |stride| {
        extra.iter().map(move |(field, width)| {
            let width = width / stride;
            quote!(usize::from(#field.is_some()) * #width)
        })
    };
    let (base, scratch, init, header, prepare, write) = match &spread {
        Some((_, width, rows)) => {
            let fields = fields(1);
            let scratch = quote!(::std::fmt::NumBuffer<usize>);
            let count = quote!(crate::request::encode::sequence_count::<#width>(
                #fixed #(+ #fields)*, crate::request::sequence::Spread::rows(&#rows)
            )?);
            let tail = lit(&format!("\r\n{words}"));
            let write = quote!(_out.header_bytes::<true, _>(b'*', _header, #tail));
            (
                quote!(#tail.len() - 2),
                scratch,
                quote!(::std::fmt::NumBuffer::new()),
                quote!(&'a [u8]),
                quote!(len.add_array(#count, _scratch)),
                write,
            )
        }
        None if extra.is_empty() => {
            let prefix = lit(&format!("*{fixed}\r\n{words}"));
            (
                quote!(#prefix.len()),
                unit.clone(),
                unit.clone(),
                unit,
                quote!(Ok((len, ()))),
                quote!(_out.extend(#prefix)),
            )
        }
        None => {
            let limit = extra.iter().map(|(_field, width)| width).sum::<usize>();
            let prefix = |count| lit(&format!("*{count}\r\n{words}"));
            let rest = (fixed + stride..=fixed + limit).step_by(stride).map(prefix);
            let first = prefix(fixed);
            let fields = fields(stride);
            (
                quote!(#first.len()),
                unit.clone(),
                unit,
                quote!(&'static [u8]),
                quote! {
                    const PREFIXES: &[&[u8]] = &[#first #(, #rest)*];
                    let prefix = PREFIXES[0 #(+ #fields)*];
                    Ok((len.add(prefix.len() - #first.len())?, prefix))
                },
                quote!(_out.extend(_header)),
            )
        }
    };
    let (result, kind) = match &method.sig.output {
        syn::ReturnType::Type(_, ty) => (quote!(#ty), super::column(ty)?),
        syn::ReturnType::Default => (quote!(()), quote!(())),
    };
    let mut borrowed = generics.clone();
    if borrow.0 {
        borrowed.params.insert(0, syn::parse_quote!('input));
    }
    let lt = quote!(#borrowed);
    if layout.iterator && iter.is_none() {
        return Err(syn::Error::new_spanned(
            name,
            "iterator requires a trailing argument list",
        ));
    }
    let stored = list(parts.iter().map(|arg| &arg.0));
    let values = list(parts.iter().map(|arg| &arg.1));
    let call = quote!(#batch::Call<#stored,#opcode>);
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
    let scope = if session.is_some() {
        quote!(bool)
    } else {
        quote!(())
    };
    let rows = iter
        .as_ref()
        .map(|input| (&input.generics, &input.signature, &checked));
    let impls = [Some((&lt, &call, &path)), rows].into_iter().flatten().map(|(bounds, ty, path)| quote! {
        impl #bounds #batch::Signature for #ty {
            type Output = #name::Output;
            type Scope = #scope;
            type PrefixScratch = #scratch;
            const PREFIX_SCRATCH: Self::PrefixScratch = #init;
            type Header<'a> = #header;
            const BASE: #length = #length::known::<{ #base #(+ <#literals as #batch::Literal>::BYTES.len())* }>();
            const SECRET: bool = #secret;
            type Path = #path;
            fn prefix<'a>(&self, len: #length, _scratch: &'a mut Self::PrefixScratch) -> Result<(#length, Self::Header<'a>), crate::request::Error> { #prepare }
            fn write_prefix<W: #target>(_out: &mut #writer<W>, _header: &Self::Header<'_>) -> Result<(), W::Fault> { #write }
        }
    }).collect::<Vec<_>>();
    calls.push(quote! {
        #access mod #name { pub type Output = #kind; }
        #(#impls)*
        #access fn #name #lt (#(#params),*) -> #call { #batch::Call::new(#values) }
    });
    if let Some(target) = session {
        leased.push(quote! {
            pub fn #name<'lease>(&'lease mut self, #args) -> impl dope::core::executor::task::Fiber<'d, Output = Result<#result, crate::ReplyFailure<'app,'d,ID>>> + use<'lease,'app,'s,'d,B,ID> {
                let port = *self.as_ref();
                let target = #target;
                let frame = match port.requests.frame() {
                    Ok(frame) => #encode,
                    Err(cause) => return Response::<'_,'_,'_,_,#result,ID>::rejected(target, cause),
                };
                Response::<'_,'_,'_,_,#result,ID>::new(target,frame,port.deadline)
            }
        });
        return Ok(());
    }
    for word in &mut layout.words {
        word.make_ascii_uppercase();
    }
    shared.insert(layout.words);
    let empty = if layout.empty {
        let (name, ..) = spread
            .ok_or_else(|| syn::Error::new_spanned(name, "empty requires an argument list"))?;
        Some(name)
    } else {
        None
    };
    let call = |name: TokenStream, encode| (quote!(#name #generics), quote!(#args), encode);
    let extra = layout
        .projection
        .map(|(ident, ty)| (call(quote!(#ident), encode.clone()), empty, quote!(#ty)));
    let iterator = iter.map(|input| {
        calls.push(input.batch);
        (input.method, None, result.clone())
    });
    let primary = (call(quote!(#name), encode), empty, result);
    for (method, empty, result) in [Some(primary), iterator, extra].into_iter().flatten() {
        direct((pooled, Some(leased), None), method, &result, None, empty);
    }
    Ok(())
}

fn wire(word: &str) -> String {
    format!("${}\r\n{word}\r\n", word.len())
}

fn field(slot: usize) -> TokenStream {
    let tail = repeat_n(syn::Index::from(1), slot);
    quote!(self.0 #(.#tail)* .0)
}

fn bound<'a>(ty: &'a syn::Type, name: &str) -> Option<&'a syn::Type> {
    let syn::Type::ImplTrait(input) = ty else {
        return None;
    };
    let syn::TypeParamBound::Trait(bound) = input.bounds.get(0)? else {
        return None;
    };
    type_arg::<false>(&bound.path, name)
}

fn scalar(ty: &syn::Type, value: &TokenStream) -> Option<(TokenStream, TokenStream)> {
    let syn::Type::Path(path) = ty else {
        return None;
    };
    let last = path.path.segments.last()?;
    let numeric = quote!(crate::request::batch::Number);
    Some(match last.ident.to_string().as_str() {
        "u8" | "u32" => (quote!(#numeric<u64>), quote!(#numeric(u64::from(#value)))),
        "u64" | "i64" | "f64" | "NonZero" => (quote!(#numeric<#ty>), quote!(#numeric(#value))),
        "GeoUnit" | "BitOperation" => (quote!(&'input [u8]), quote!(#value.0)),
        _ => return None,
    })
}

fn argument_list<'a>(
    ty: &'a syn::Type,
    generics: &syn::Generics,
) -> Option<(&'a syn::Type, usize)> {
    let element = slice_element::<false>(ty)?;
    let width = match element {
        syn::Type::Reference(_) => 1,
        syn::Type::Tuple(pair) => pair.elems.len(),
        syn::Type::Path(path) if generics.type_params().any(|p| path.path.is_ident(&p.ident)) => 1,
        _ => return None,
    };
    Some((element, width))
}

fn slice_element<const IMMUTABLE: bool>(ty: &syn::Type) -> Option<&syn::Type> {
    let syn::Type::Reference(borrow) = ty else {
        return None;
    };
    let syn::Type::Slice(slice) = &*borrow.elem else {
        return None;
    };
    (!IMMUTABLE || borrow.mutability.is_none()).then_some(&*slice.elem)
}

fn is_bytes(ty: &syn::Type) -> bool {
    matches!(slice_element::<true>(ty), Some(syn::Type::Path(path)) if path.path.is_ident("u8"))
}
