use crate::ext;

pub(crate) fn derive(mut input: syn::DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    use syn::{Data, Ident};
    let name = &input.ident;
    let mode = attr(&input.attrs)?
        .map(|a| a.parse_args::<Ident>())
        .transpose()?;
    let mut row = proc_macro2::TokenStream::new();
    let read = match input.data {
        Data::Struct(data) => {
            let fields = &data.fields;
            let width = fields.len();
            let is_flat = matches!(&mode, Some(id) if id == "flat");
            let least = fields
                .iter()
                .rposition(|f| ext::inner(&f.ty, "Option").is_none())
                .map_or(0, |i| i + 1);
            match mode {
                Some(id) if id == "map" || id == "lines" => named(fields, id == "lines")?,
                Some(id) if !is_flat || width == 0 => {
                    return ext::reject(id, "expected flat, map or lines on a nonempty struct");
                }
                _ if is_flat || width != 0 && least == width => {
                    row = rows(fields, is_flat);
                    quote::quote! {
                        reply.list(#width)?;
                        Self::row(reply)
                    }
                }
                _ => {
                    let body = fields.members().zip(fields.iter()).enumerate().map(
                        |(i, (member, field))| {
                            let ty = &field.ty;
                            let value = quote::quote!(<#ty as ::redis::Shape>::read(reply)?);
                            if i < least {
                                quote::quote!(#member: #value)
                            } else {
                                quote::quote!(#member: if n > #i { #value } else { None })
                            }
                        },
                    );
                    quote::quote! {
                        match reply.next()? {
                            ::redis::wire::Item::List(n) if (#least..=#width).contains(&n) =>
                                Ok(Self { #(#body,)* }),
                            other => other.wrong("a list of the declared width"),
                        }
                    }
                }
            }
        }
        Data::Enum(data) if mode.is_none() => variants(data)?,
        _ => return ext::reject(name, "expected a struct or a tagged enum"),
    };
    for ty in input.generics.type_params_mut() {
        use syn::parse_quote;
        ty.bounds.push(parse_quote!(::redis::Shape));
    }
    let (params, args, clause) = input.generics.split_for_impl();
    Ok(quote::quote! {
        impl #params ::redis::Shape for #name #args #clause {
            #row
            fn read(reply: &mut ::redis::wire::Reply<'_>) -> ::core::result::Result<Self, ::redis::Error> {
                #read
            }
        }
    })
}

fn attr(attrs: &[syn::Attribute]) -> syn::Result<Option<&syn::Attribute>> {
    let mut attrs = attrs.iter().filter(|a| a.path().is_ident("shape"));
    let first = attrs.next();
    if let Some(extra) = attrs.next() {
        return ext::reject(extra, "duplicate shape");
    }
    Ok(first)
}

fn values(fields: &syn::Fields) -> proc_macro2::TokenStream {
    let names = fields.members();
    let types = fields.iter().map(|f| &f.ty);
    quote::quote!(#(#names: <#types as ::redis::Shape>::read(reply)?,)*)
}

/// how its fields lie side by side with those of the next one
fn rows(fields: &syn::Fields, is_flat: bool) -> proc_macro2::TokenStream {
    let width = fields.len();
    let body = values(fields);
    let front = fields.iter().next().filter(|_front| is_flat);
    let flat = front.map(|front| {
        let ty = &front.ty;
        quote::quote!(const FLAT: bool = <#ty as ::redis::Shape>::WIDTH != 0;)
    });
    quote::quote! {
        const WIDTH: usize = #width;
        #flat
        fn row(reply: &mut ::redis::wire::Reply<'_>) -> ::core::result::Result<Self, ::redis::Error> {
            Ok(Self { #body })
        }
    }
}

fn named(fields: &syn::Fields, lines: bool) -> syn::Result<proc_macro2::TokenStream> {
    let syn::Fields::Named(fields) = fields else {
        return ext::reject(fields, "expected named fields");
    };
    let mut slots = proc_macro2::TokenStream::new();
    let mut arms = proc_macro2::TokenStream::new();
    let mut result = proc_macro2::TokenStream::new();
    for (i, field) in fields.named.iter().enumerate() {
        use quote::format_ident;
        let Some(name) = &field.ident else {
            return ext::reject(field, "expected a field name");
        };
        let ty = &field.ty;
        let slot = format_ident!("v{i}");
        let key = ext::name(name);
        let bytes = syn::LitByteStr::new(key.as_bytes(), name.span());
        slots.extend(quote::quote!(let mut #slot = None;));
        let read = quote::quote!(<#ty as ::redis::Shape>::read(reply)?);
        if ext::inner(ty, "Option").is_some() {
            arms.extend(quote::quote!(#bytes => #slot = #read,));
            result.extend(quote::quote!(#name: #slot,));
        } else {
            arms.extend(quote::quote!(#bytes => #slot = Some(#read),));
            result.extend(quote::quote!(#name: #slot.ok_or(::redis::Error::Form {
                wanted: #key, found: "missing field",
            })?,));
        }
    }
    let scan = if lines {
        quote::quote! {
            for (key, mut value) in reply.lines()? {
                let reply = &mut value;
                match key { #arms _ => {} }
            }
        }
    } else {
        quote::quote! {
            for _ in 0..reply.pairs()? {
                match reply.name()? { #arms _ => reply.skip()?, }
            }
        }
    };
    Ok(quote::quote!(#slots #scan Ok(Self { #result })))
}

fn variants(data: syn::DataEnum) -> syn::Result<proc_macro2::TokenStream> {
    let mut integer = proc_macro2::TokenStream::new();
    let mut tags = proc_macro2::TokenStream::new();
    for variant in &data.variants {
        use syn::Meta;
        let id = &variant.ident;
        let Some(attr) = attr(&variant.attrs)? else {
            return ext::reject(id, "expected integer or tag");
        };
        let body = values(&variant.fields);
        let width = variant.fields.len() + 1;
        match attr.parse_args::<Meta>()? {
            Meta::Path(path) if path.is_ident("integer") && width == 2 && integer.is_empty() => {
                integer = quote::quote! {
                    if let ::redis::wire::Item::Integer(_) = reply.peek()? {
                        return Ok(Self::#id { #body });
                    }
                };
            }
            Meta::NameValue(pair) if pair.path.is_ident("tag") => {
                use syn::{Expr, Lit};
                let tag = match pair.value {
                    Expr::Lit(value) => match value.lit {
                        Lit::Str(s) => {
                            let bytes = syn::LitByteStr::new(s.value().as_bytes(), s.span());
                            quote::quote!(::redis::wire::Item::Text(#bytes))
                        }
                        Lit::Int(n) => quote::quote!(::redis::wire::Item::Integer(#n)),
                        other => return ext::reject(other, "expected a string or integer tag"),
                    },
                    other => return ext::reject(other, "expected a literal tag"),
                };
                tags.extend(quote::quote!((#width, #tag) => Ok(Self::#id { #body }),));
            }
            _ => return ext::reject(attr, "expected one integer variant or a tag"),
        }
    }
    Ok(quote::quote! {
        #integer
        match reply.next()? {
            ::redis::wire::Item::List(n) if n != 0 => match (n, reply.next()?) {
                #tags
                (_, other) => other.wrong("a known tag and its fields"),
            },
            other => other.wrong("a tagged list"),
        }
    })
}
