use crate::{backend::Names, database::Dialect};
use proc_macro2::TokenStream;
use quote::quote;
use std::slice;
use syn::visit::Visit as _;

pub(super) struct Model {
    pub(super) name: syn::Ident,
    table: String,
    fields: Vec<Field>,
}

struct Field {
    name: syn::Ident,
    ty: syn::Type,
    column: String,
}

impl Model {
    pub(super) fn is_named(&self, id: &syn::Ident) -> bool {
        self.table.eq_ignore_ascii_case(&crate::ext::name(id))
    }

    fn columns(&self) -> impl Iterator<Item = &str> {
        self.fields.iter().map(|field| field.column.as_str())
    }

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
            .unwrap_or_else(|| table_name(&item.ident.to_string()));
        let mut columns = Vec::with_capacity(fields.named.len());
        for field in &mut fields.named {
            let Some(name) = field.ident.clone() else {
                return Err(syn::Error::new_spanned(
                    field,
                    "expected a named model field",
                ));
            };
            let column =
                attribute(&mut field.attrs, "column")?.unwrap_or_else(|| crate::ext::name(&name));
            columns.push(Field {
                name,
                ty: field.ty.clone(),
                column: ident(&column),
            });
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
        let row = model.emit(item, dialect);
        Ok(Some((model, row)))
    }
}

fn attribute(attrs: &mut Vec<syn::Attribute>, name: &str) -> syn::Result<Option<String>> {
    let Some(index) = attrs.iter().position(|attr| attr.path().is_ident(name)) else {
        return Ok(None);
    };
    let literal: syn::LitStr = attrs.remove(index).parse_args()?;
    let value = literal.value();
    if value.contains('\0') {
        return Err(syn::Error::new_spanned(
            literal,
            "database identifier contains NUL",
        ));
    }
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

pub(super) fn column(alias: usize, name: &str, qualify: bool) -> String {
    if qualify {
        format!("q{alias}.{name}")
    } else {
        name.to_owned()
    }
}

pub(super) enum Scope<'a> {
    Value(usize, &'a syn::Type),
    Model(&'a Model, usize, bool),
    Pair(Box<[Self; 2]>),
}

impl<'a> Scope<'a> {
    pub(super) fn last_alias(&self) -> usize {
        match self {
            Self::Model(_, alias, _) => *alias,
            Self::Value(..) => 0,
            Self::Pair(pair) => pair[1].last_alias(),
        }
    }

    pub(super) fn leaves<'s>(&'s self, out: &mut Vec<&'s Self>) {
        match self {
            Self::Model(..) | Self::Value(..) => out.push(self),
            Self::Pair(pair) => {
                for side in pair.iter() {
                    side.leaves(out);
                }
            }
        }
    }

    pub(super) fn outer(&mut self) {
        match self {
            Self::Model(_, _, nullable) => *nullable = true,
            Self::Value(..) => unreachable!("relation"),
            Self::Pair(pair) => {
                for side in pair.iter_mut() {
                    side.outer();
                }
            }
        }
    }

    pub(super) fn input(&self, dialect: Dialect) -> TokenStream {
        match self {
            Self::Value(_, ty) => quote!(#ty),
            Self::Model(model, _, _) => {
                let name = &model.name;
                match dialect {
                    Dialect::Postgres => quote!(#name),
                    Dialect::Sqlite => {
                        let view = quote::format_ident!("{name}View");
                        quote!(#view<'_>)
                    }
                }
            }
            Self::Pair(pair) => {
                let [left, right] = pair.each_ref().map(|side| side.input(dialect));
                quote!((#left, #right))
            }
        }
    }

    pub(super) fn source(&self) -> String {
        match self {
            Self::Model(model, alias, _) => {
                let table = model
                    .table
                    .split('.')
                    .map(ident)
                    .collect::<Vec<_>>()
                    .join(".");
                format!("{table} AS q{alias}")
            }
            Self::Pair(pair) => pair[0].source(),
            Self::Value(..) => unreachable!("relation"),
        }
    }

    pub(super) fn columns(&self, columns: &mut Vec<String>, qualify: bool) -> TokenStream {
        match self {
            Self::Value(slot, ty) => {
                columns.push(format!("input.f{slot}"));
                quote!(#ty)
            }
            Self::Model(model, alias, nullable) => {
                columns.extend(model.columns().map(|name| column(*alias, name, qualify)));
                let name = &model.name;
                if *nullable {
                    quote!(::core::option::Option<#name>)
                } else {
                    quote!(#name)
                }
            }
            Self::Pair(pair) => {
                let [left, right] = pair.each_ref().map(|side| side.columns(columns, qualify));
                quote!((#left, #right))
            }
        }
    }

    pub(super) fn has_cols(&self, fields: &mut slice::Iter<'_, String>) -> bool {
        match self {
            Self::Model(model, alias, _) => {
                let prefix = format!("q{alias}.");
                model.columns().all(|name| {
                    fields
                        .next()
                        .is_some_and(|sql| sql.strip_prefix(&prefix) == Some(name))
                })
            }
            Self::Pair(pair) => pair.iter().all(|side| side.has_cols(fields)),
            Self::Value(..) => false,
        }
    }

    pub(super) fn column(
        &self,
        field: &syn::ExprField,
    ) -> syn::Result<(usize, &'a str, &'a syn::Type)> {
        let Self::Model(model, alias, _) = self else {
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
        let field = model
            .fields
            .iter()
            .find(|field| field.name == *name)
            .ok_or_else(|| syn::Error::new_spanned(name, "unknown model field"))?;
        Ok((*alias, &field.column, &field.ty))
    }
}

impl Model {
    fn emit(&self, input: &mut syn::ItemStruct, dialect: Dialect) -> TokenStream {
        let name = &self.name;
        let view = quote::format_ident!("{name}View");
        let vis = &input.vis;
        let row = dialect.row();
        let root = dialect.root();
        let mut names = Names::default();
        names.visit_item_struct(input);
        let ids: Vec<_> = self.fields.iter().map(|field| &field.name).collect();
        let types: Vec<_> = self.fields.iter().map(|field| &field.ty).collect();
        let shape = shape(&types, &row);
        match dialect {
            Dialect::Postgres => {
                let record = names.fresh(&format!("__{name}Record_"));
                let params: Vec<_> = input
                    .fields
                    .iter_mut()
                    .map(|field| {
                        let param = names.fresh("__CartelField_");
                        field.ty = syn::parse_quote!(#param);
                        param
                    })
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
                            Ok(#view { #(#ids: <#types as #row>::decode(reader)?,)* })
                        }
                        fn decode_owned(reader: &mut #root::protocol::value::decode::RowReader<'_>)
                            -> Result<Self, #root::Error>
                        {
                            Ok(Self { #(#ids: <#types as #row>::decode_owned(reader)?,)* })
                        }
                    }
                    impl #root::schema::retained::Retain for #name {
                        type Retained<'p, 'd: 'p> = #record<#(<#types as #root::schema::retained::Retain>::Retained<'p, 'd>),*>;
                        fn retain<'p, 'd: 'p>(reader: &mut #root::schema::retained::Reader<'_, 'p, 'd>)
                            -> Result<Self::Retained<'p, 'd>, #root::Error>
                        {
                            Ok(#record { #(#ids: <#types as #root::schema::retained::Retain>::retain(reader)?,)* })
                        }
                    }
                }
            }
            Dialect::Sqlite => {
                let lease = names.fresh("__cartel_lease_");
                let item = names.fresh("__CartelItem");
                let access = input.fields.iter().map(|field| &field.vis);
                let tokens = quote! {
                    #[derive(Clone, Copy)]
                    #vis struct #view<'row> {
                        #(#access #ids: <#types as #row>::Borrowed<'row>,)*
                        #vis #lease: ::core::marker::PhantomData<&'row ()>,
                    }
                    unsafe impl #row for #name {
                        const N_COLS: usize = 0 #(+ <#types as #row>::N_COLS)*;
                        type Description = #shape;
                        type Borrowed<'row> = #view<'row>;
                        fn borrow<'row>(reader: &mut #root::row::raw::Reader<'row>)
                            -> Result<Self::Borrowed<'row>, #root::Error>
                        {
                            Ok(#view { #(#ids: <#types as #row>::borrow(reader)?,)* #lease: ::core::marker::PhantomData })
                        }
                        fn retain<'source, 'arena, #item: Copy + 'arena>(
                            value: Self::Borrowed<'source>,
                            state: &mut #root::row::raw::Retainer<'arena, #item>,
                        ) -> Result<Self::Borrowed<'arena>, #root::Error> {
                            Ok(#view { #(#ids: <#types as #row>::retain::<#item>(value.#ids, state)?,)* #lease: ::core::marker::PhantomData })
                        }
                    }
                };
                input.fields = syn::Fields::Unit;
                input.semi_token = Some(Default::default());
                tokens
            }
        }
    }
}

fn shape(fields: &[&syn::Type], row: &TokenStream) -> TokenStream {
    match fields {
        [] => quote!(()),
        [only] => quote!(<#only as #row>::Description),
        _ => {
            let middle = fields.len() / 2;
            let left = shape(&fields[..middle], row);
            let right = shape(&fields[middle..], row);
            quote!((#left, #right))
        }
    }
}
