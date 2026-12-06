use crate::{backend::Names, database::Dialect};
use proc_macro2::TokenStream;
use quote::quote;
use std::mem;
use syn::visit::Visit as _;

pub(super) struct Model {
    pub(super) name: syn::Ident,
    table: String,
    fields: Vec<(syn::Ident, syn::Type, String)>,
}

impl Model {
    pub(super) fn parse(
        item: &mut syn::ItemStruct,
        dialect: Dialect,
    ) -> syn::Result<Option<(Self, TokenStream)>> {
        let syn::Fields::Named(fields) = &mut item.fields else {
            return Ok(None);
        };
        if !item.generics.params.is_empty() || item.generics.where_clause.is_some() {
            return Err(syn::Error::new_spanned(
                &item.generics,
                "database models are concrete",
            ));
        }
        let table = attribute(&mut item.attrs, "table")?
            .map(|name| name.value())
            .unwrap_or_else(|| table_name(&item.ident.to_string()));
        let mut columns = Vec::with_capacity(fields.named.len());
        for field in &mut fields.named {
            let Some(name) = field.ident.clone() else {
                return Err(syn::Error::new_spanned(
                    field,
                    "expected a named model field",
                ));
            };
            let column = attribute(&mut field.attrs, "column")?
                .map(|name| name.value())
                .unwrap_or_else(|| crate::ext::name(&name));
            columns.push((name, field.ty.clone(), column));
        }
        if fields.named.is_empty() || fields.named.len() > i16::MAX as usize {
            return Err(syn::Error::new_spanned(
                &fields.named,
                "database row field count",
            ));
        }
        let model = Self {
            name: item.ident.clone(),
            table,
            fields: columns,
        };
        let row = emit(item, dialect);
        Ok(Some((model, row)))
    }
}

fn attribute(attrs: &mut Vec<syn::Attribute>, name: &str) -> syn::Result<Option<syn::LitStr>> {
    let Some(index) = attrs.iter().position(|attr| attr.path().is_ident(name)) else {
        return Ok(None);
    };
    let value = attrs.remove(index).parse_args()?;
    if let Some(repeated) = attrs.iter().find(|attr| attr.path().is_ident(name)) {
        return Err(syn::Error::new_spanned(
            repeated,
            "duplicate database attribute",
        ));
    }
    Ok(Some(value))
}

fn table_name(name: &str) -> String {
    let mut result = String::new();
    for (index, letter) in name.trim_start_matches("r#").chars().enumerate() {
        if index != 0 && letter.is_uppercase() {
            result.push('_');
        }
        result.extend(letter.to_lowercase());
    }
    if !result.ends_with('s') {
        result.push('s');
    }
    result
}

pub(super) fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(super) enum Scope<'a> {
    Model(&'a Model, usize),
    Pair(Box<[Self; 2]>),
}

impl<'a> Scope<'a> {
    pub(super) fn source(&self) -> String {
        match self {
            Self::Model(model, alias) => {
                let table = model
                    .table
                    .split('.')
                    .map(ident)
                    .collect::<Vec<_>>()
                    .join(".");
                format!("{table} AS q{alias}")
            }
            Self::Pair(pair) => pair[0].source(),
        }
    }

    pub(super) fn columns(&self, columns: &mut Vec<String>) -> TokenStream {
        match self {
            Self::Model(model, alias) => {
                columns.extend(
                    model
                        .fields
                        .iter()
                        .map(|(_, _, name)| format!("q{alias}.{}", ident(name))),
                );
                let name = &model.name;
                quote!(#name)
            }
            Self::Pair(pair) => {
                let [left, right] = pair.as_ref();
                let left = left.columns(columns);
                let right = right.columns(columns);
                quote!((#left, #right))
            }
        }
    }

    pub(super) fn column(
        &self,
        field: &syn::ExprField,
    ) -> syn::Result<(usize, &'a str, &'a syn::Type)> {
        let Self::Model(model, alias) = self else {
            return Err(syn::Error::new_spanned(
                field,
                "select the joined model first",
            ));
        };
        let syn::Member::Named(name) = &field.member else {
            return Err(syn::Error::new_spanned(
                field,
                "expected a named model field",
            ));
        };
        let (_, ty, sql) = model
            .fields
            .iter()
            .find(|(field, _, _)| field == name)
            .ok_or_else(|| syn::Error::new_spanned(name, "unknown model field"))?;
        Ok((*alias, sql, ty))
    }
}

fn emit(input: &mut syn::ItemStruct, dialect: Dialect) -> TokenStream {
    let fields = &input.fields;
    let name = input.ident.clone();
    let view = quote::format_ident!("{name}View");
    let vis = input.vis.clone();
    let row = dialect.row();
    let (root, read) = match dialect {
        Dialect::Postgres => (quote!(::cartel_pg), quote!(decode)),
        Dialect::Sqlite => (quote!(::cartel_sqlite), quote!(borrow)),
    };
    let mut names = Names::default();
    names.visit_item_struct(input);
    let reads: Vec<_> = fields
        .iter()
        .map(|field| {
            let id = &field.ident;
            let ty = &field.ty;
            quote!(#id: <#ty as #row>::#read(reader)?)
        })
        .collect();
    let descs: Vec<_> = fields
        .iter()
        .map(|field| {
            let ty = &field.ty;
            quote!(<#ty as #row>::Description)
        })
        .collect();
    let shape = shape(&descs);
    match dialect {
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
            let params: Vec<_> = fields
                .iter()
                .map(|_| names.fresh("__CartelField_"))
                .collect();
            let types: Vec<_> = input
                .fields
                .iter_mut()
                .zip(&params)
                .map(|(field, param)| mem::replace(&mut field.ty, syn::parse_quote!(#param)))
                .collect();
            input.ident = record.clone();
            input.generics = syn::parse_quote!(<#(#params),*>);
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
            let tokens = quote! {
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
            };
            input.fields = syn::Fields::Unit;
            input.semi_token = Some(Default::default());
            tokens
        }
    }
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
