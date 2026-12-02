use crate::{backend, database::Dialect};
use proc_macro2::TokenStream;
use quote::quote;
use syn::visit::Visit as _;

pub(crate) fn emit(input: &mut syn::ItemStruct, dialect: Dialect) -> syn::Result<TokenStream> {
    if !input.generics.params.is_empty() || input.generics.where_clause.is_some() {
        return Err(syn::Error::new_spanned(
            &input.generics,
            "database rows are concrete",
        ));
    }
    let fields = backend::fields(input)?;
    if fields.is_empty() || fields.len() > i16::MAX as usize {
        return Err(syn::Error::new_spanned(fields, "database row field count"));
    }
    let name = input.ident.clone();
    let view = quote::format_ident!("{name}View");
    let vis = input.vis.clone();
    let (root, row, read) = match dialect {
        Dialect::Postgres => (
            quote!(::cartel_pg),
            quote!(::cartel_pg::schema::Row),
            quote!(decode),
        ),
        Dialect::Sqlite => (
            quote!(::cartel_sqlite),
            quote!(::cartel_sqlite::row::raw::Decode),
            quote!(borrow),
        ),
    };
    let mut names = backend::Names::default();
    names.visit_item_struct(input);
    let reads: Vec<_> = fields
        .iter()
        .map(|field| {
            let id = &field.ident;
            let ty = &field.ty;
            quote!(#id: <#ty as #row>::#read(reader)?)
        })
        .collect();
    let descriptions: Vec<_> = fields
        .iter()
        .map(|field| {
            let ty = &field.ty;
            quote!(<#ty as #row>::Description)
        })
        .collect();
    let shape = shape(&descriptions);
    Ok(match dialect {
        Dialect::Postgres => {
            let owned: Vec<_> = fields
                .iter()
                .map(|field| {
                    let id = &field.ident;
                    let ty = &field.ty;
                    quote!(#id: <#ty as #row>::decode_owned(reader)?)
                })
                .collect();
            let record = names.fresh(&format!("__{name}Record_"));
            let parameters: Vec<_> = fields
                .iter()
                .map(|_| names.fresh("__CartelField_"))
                .collect();
            let types: Vec<_> = input
                .fields
                .iter_mut()
                .zip(&parameters)
                .map(|(field, parameter)| {
                    std::mem::replace(&mut field.ty, syn::parse_quote!(#parameter))
                })
                .collect();
            input.ident = record.clone();
            input.generics = syn::parse_quote!(<#(#parameters),*>);
            input.attrs.push(syn::parse_quote!(#[doc(hidden)]));
            quote! {
                #vis type #name = #record<#(#types),*>;
                #vis type #view<'row> = #record<#(<#types as #row>::View<'row>),*>;

                impl #row for #name {
                    type Description = #shape;
                    type View<'row> = #view<'row>;
                    fn decode<'row>(reader: &mut #root::protocol::value::decode::RowReader<'row>)
                        -> Result<Self::View<'row>, #root::Error>
                    {
                        Ok(#view { #(#reads,)* })
                    }
                    fn decode_owned(reader: &mut #root::protocol::value::decode::RowReader<'_>)
                        -> Result<Self, #root::Error>
                    {
                        Ok(Self { #(#owned,)* })
                    }
                }
            }
        }
        Dialect::Sqlite => {
            let lease = names.fresh("__cartel_lease_");
            let item = names.fresh("__CartelItem");
            let declared = fields.iter().map(|field| {
                let id = &field.ident;
                let vis = &field.vis;
                let ty = &field.ty;
                quote!(#vis #id: <#ty as #row>::Borrowed<'row>)
            });
            let count = fields.iter().map(|field| {
                let ty = &field.ty;
                quote!(<#ty as #row>::N_COLS)
            });
            let retained = fields.iter().map(|field| {
                let id = &field.ident;
                let ty = &field.ty;
                quote!(#id: <#ty as #row>::retain::<#item>(value.#id, state)?)
            });
            quote! {
                #[derive(Clone, Copy)]
                #vis struct #view<'row> {
                    #(#declared,)*
                    #vis #lease: ::core::marker::PhantomData<&'row ()>,
                }
                unsafe impl #row for #name {
                    const N_COLS: usize = 0 #(+ #count)*;
                    type Description = #shape;
                    type Borrowed<'row> = #view<'row>;
                    fn borrow<'row>(reader: &mut #root::row::raw::Reader<'row>)
                        -> Result<Self::Borrowed<'row>, #root::Error>
                    {
                        Ok(#view { #(#reads,)* #lease: ::core::marker::PhantomData })
                    }
                    fn retain<'source, 'arena, #item: Copy + 'arena>(
                        value: Self::Borrowed<'source>,
                        state: &mut #root::row::raw::Retainer<'arena, #item>,
                    ) -> Result<Self::Borrowed<'arena>, #root::Error> {
                        Ok(#view { #(#retained,)* #lease: ::core::marker::PhantomData })
                    }
                }
            }
        }
    })
}

fn shape(fields: &[TokenStream]) -> TokenStream {
    match fields {
        [] => quote!(()),
        [only] => only.clone(),
        _ => {
            let middle = fields.len() / 2;
            let left = shape(&fields[..middle]);
            let right = shape(&fields[middle..]);
            quote!((#left, #right))
        }
    }
}
