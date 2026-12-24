use syn::{parse, punctuated};

pub(super) struct Each {
    types: punctuated::Punctuated<syn::Type, syn::Token![,]>,
    items: proc_macro2::TokenStream,
}

impl parse::Parse for Each {
    fn parse(input: parse::ParseStream<'_>) -> syn::Result<Self> {
        use syn::bracketed;
        let types;
        bracketed!(types in input);
        Ok(Self {
            types: types.parse_terminated(parse::Parse::parse, syn::Token![,])?,
            items: input.parse()?,
        })
    }
}

fn fill(items: proc_macro2::TokenStream, ty: &syn::Type) -> proc_macro2::TokenStream {
    use quote::ToTokens as _;
    let mut out = proc_macro2::TokenStream::new();
    for token in items {
        use proc_macro2::TokenTree;
        match token {
            TokenTree::Ident(name) if name == "Each" => ty.to_tokens(&mut out),
            TokenTree::Group(group) => {
                use proc_macro2::Group;
                let mut inner = Group::new(group.delimiter(), fill(group.stream(), ty));
                inner.set_span(group.span());
                inner.to_tokens(&mut out);
            }
            token => token.to_tokens(&mut out),
        }
    }
    out
}

impl Each {
    pub(super) fn emit(self) -> proc_macro2::TokenStream {
        let mut out = proc_macro2::TokenStream::new();
        for ty in &self.types {
            out.extend(fill(self.items.clone(), ty));
        }
        out
    }
}
