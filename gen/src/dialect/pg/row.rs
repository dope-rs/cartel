use crate::backend;
use proc_macro2::TokenStream;
use syn::visit::Visit as _;

pub(crate) struct Row<'a>(pub(crate) &'a syn::DeriveInput);

fn product(
    fields: &mut syn::punctuated::Pairs<'_, syn::Field, syn::Token![,]>,
    following: usize,
) -> (TokenStream, TokenStream) {
    if following == 0 {
        let mut shape = TokenStream::new();
        let mut pattern = TokenStream::new();
        for pair in fields.take(1) {
            let field = pair.into_value();
            quote::ToTokens::to_tokens(&field.ty, &mut shape);
            quote::ToTokens::to_tokens(&field.ident, &mut pattern);
        }
        return (shape, pattern);
    }
    let left = (following - 1) / 2;
    let (head_ty, head) = product(fields, left);
    let (tail_ty, tail) = product(fields, following - 1 - left);
    (
        quote::quote! { (#head_ty, #tail_ty) },
        quote::quote! { (#head, #tail) },
    )
}

impl Row<'_> {
    pub(crate) fn emit(self) -> syn::Result<TokenStream> {
        let input = self.0;
        if !input.generics.params.is_empty() || input.generics.where_clause.is_some() {
            return Err(syn::Error::new_spanned(
                &input.generics,
                "#[derive(PgRow)] does not support generic structs",
            ));
        }
        let syn::Data::Struct(data) = &input.data else {
            return Err(syn::Error::new_spanned(
                input,
                "PgRow requires named fields",
            ));
        };
        let syn::Fields::Named(fields) = &data.fields else {
            return Err(syn::Error::new_spanned(
                input,
                "PgRow requires named fields",
            ));
        };
        if fields.named.is_empty() || fields.named.len() > i16::MAX as usize {
            return Err(syn::Error::new_spanned(
                fields,
                format!(
                    "PostgreSQL row requires 1..={} fields; actual={}",
                    i16::MAX,
                    fields.named.len()
                ),
            ));
        }
        let name = &input.ident;
        let fields = fields.named.pairs();
        let (shape, pattern) = product(&mut fields.clone(), fields.len() - 1);
        let row = quote::format_ident!("{name}View");
        let mut reserved = backend::Names::default();
        reserved.visit_derive_input(input);
        let lease = reserved.fresh("__cartel_lease_");
        let vis = &input.vis;
        let decls = fields.clone().map(|pair| {
            let field = pair.into_value();
            let name = &field.ident;
            let vis = &field.vis;
            let ty = &field.ty;
            quote::quote! { #vis #name: <#ty as ::cartel_pg::schema::Field>::View<'row> }
        });
        let names = fields.map(|pair| &pair.into_value().ident);
        let owned = names.clone();
        Ok(quote::quote! {
            #[derive(Clone, Copy)]
            #vis struct #row<'row> {
                #(#decls,)*
                #lease: ::core::marker::PhantomData<&'row ()>,
            }

            impl ::cartel_pg::schema::Project for #name {
                type Fields = #shape;
                type View<'row> = #row<'row>;

                fn project<'row>(#pattern: <Self::Fields as ::cartel_pg::schema::Row>::View<'row>) -> Self::View<'row> {
                    #row { #(#names,)* #lease: ::core::marker::PhantomData }
                }

                fn from_fields(#pattern: Self::Fields) -> Self {
                    Self { #(#owned,)* }
                }
            }
        })
    }
}
