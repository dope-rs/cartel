use crate::{
    backend::Names,
    database::{Dialect, fields::Column, imported},
    ext,
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use std::{collections::BTreeMap, mem, slice};
use syn::visit::Visit as _;

pub(super) struct Model {
    pub(super) name: syn::Ident,
    pub(super) table: String,
    fields: Vec<(String, String)>,
    types: Vec<syn::Type>,
}

impl Model {
    pub(super) fn import(item: &mut syn::ItemUse, index: usize) -> syn::Result<Option<Self>> {
        let mut attrs = item.attrs.extract_if(.., |a| a.path().is_ident("model"));
        let Some(attr) = attrs.next() else {
            return Ok(None);
        };
        attr.meta.require_path_only()?;
        if let Some(other) = attrs.next() {
            return Err(syn::Error::new_spanned(other, "duplicate model import"));
        }
        let mut path = &item.tree;
        while let syn::UseTree::Path(part) = path {
            path = &part.tree;
        }
        let name = match path {
            syn::UseTree::Name(name) => &name.ident,
            syn::UseTree::Rename(name) => &name.rename,
            _ => return Err(syn::Error::new_spanned(path, "import one model")),
        };
        Ok(Some(Self {
            name: name.clone(),
            table: index.to_string(),
            fields: Vec::new(),
            types: Vec::new(),
        }))
    }

    fn metadata(&self, item: &syn::ItemStruct, mapped: bool, output: &mut TokenStream) {
        let name = &self.name;
        let vis = &item.vis;
        let table = format!("\"{}\"", self.table);
        let mut methods = TokenStream::new();
        let mut parts = TokenStream::new();
        let count = self.fields.len();
        let mut bytes = count - 1;
        let mut mapped = mapped.then(BTreeMap::new);
        for (i, (field, ((member, sql), ty))) in item.fields.iter().zip(self.fields()).enumerate() {
            let access = &field.vis;
            let key = format_ident!("__cartel_column_{member}");
            let first = mapped
                .as_mut()
                .map_or(i, |names| *names.entry(sql).or_insert(i));
            methods.extend(quote! {
                #[doc(hidden)]
                #access const fn #key() -> (usize, &'static str, usize) { (#i, #sql, #first) }
            });
            output.extend(quote! {
                impl ::cartel_pg::sql::Column<#i> for #name {
                    type Value = #ty;
                }
            });
            if i != 0 {
                parts.extend(quote!(",",));
            }
            parts.extend(quote!(prefix, #sql,));
            bytes += sql.len();
        }
        output.extend([quote! {
            impl #name {
                #methods
                #[doc(hidden)] #vis const __CARTEL_SQL_TABLE: &'static str = #table;
                #[doc(hidden)] #vis const __CARTEL_COLUMN_SIZE: (usize, usize) = (#bytes, #count);
                #[doc(hidden)] #vis const fn __cartel_columns<const N: usize>(prefix: &str)
                    -> ::core::result::Result<[u8; N], ::cartel_pg::sql::LengthError> {
                    ::cartel_pg::sql::Parts(&[#parts]).join()
                }
            }
        }]);
    }

    pub(super) fn is_import(&self) -> bool {
        self.fields.is_empty()
    }

    fn fields(&self) -> impl Iterator<Item = (&(String, String), &syn::Type)> {
        self.fields.iter().zip(&self.types)
    }

    fn columns(&self) -> impl Iterator<Item = &str> {
        self.fields.iter().map(|field| field.1.as_str())
    }

    pub(super) fn parse(
        item: &mut syn::ItemStruct,
        dialect: Dialect,
        root: &TokenStream,
        stem: &str,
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
        let mut table = None;
        for attr in item.attrs.extract_if(.., |a| a.path().is_ident("table")) {
            rename(&mut table, attr)?;
        }
        let table = table.unwrap_or_else(|| table_name(stem));
        let count = fields.named.len();
        let mut columns = Vec::with_capacity(count);
        let mut key = String::new();
        let mut mapped = false;
        for field in &mut fields.named {
            let name = field
                .ident
                .as_ref()
                .ok_or_else(|| syn::Error::new_spanned(&*field, "expected a named model field"))?;
            let mut column = None;
            let mut pk = false;
            for attr in field.attrs.extract_if(.., |a| {
                a.path().is_ident("column") || a.path().is_ident("pk")
            }) {
                if attr.path().is_ident("column") {
                    rename(&mut column, attr)?;
                } else if pk {
                    return Err(syn::Error::new_spanned(
                        attr,
                        "duplicate primary key marker",
                    ));
                } else {
                    attr.meta.require_path_only()?;
                    pk = true;
                }
            }
            mapped |= column.is_some();
            let name = ext::name(name);
            let column = column.as_deref().unwrap_or(&name);
            let sql = format!("\"{}\"", escaped(column));
            if pk {
                if !key.is_empty() {
                    key.push(',');
                }
                let mut bytes = column.bytes();
                let plain = bytes
                    .next()
                    .is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
                    && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
                key.push_str(if plain { column } else { &sql });
            }
            columns.push((name, sql));
        }
        if count == 0 || count > i16::MAX as usize {
            return Err(syn::Error::new_spanned(
                &fields.named,
                "database row field count",
            ));
        }
        let key = (!key.is_empty()).then(|| quote!(const PRIMARY_KEY: &'static str = #key;));
        let meta = quote!(const TABLE: &'static str = #table; #key);
        let mut model = Self {
            name: item.ident.clone(),
            table: if table.contains(['"', '.']) {
                escaped(&table).replace('.', "\".\"")
            } else {
                table
            },
            fields: columns,
            types: Vec::with_capacity(count),
        };
        let row = model.emit(item, dialect, root, stem, meta, mapped);
        Ok(Some((model, row)))
    }
}

fn rename(name: &mut Option<String>, attr: syn::Attribute) -> syn::Result<()> {
    if name.is_some() {
        return Err(syn::Error::new_spanned(
            attr,
            "duplicate database attribute",
        ));
    }
    let literal: syn::LitStr = attr.parse_args()?;
    let value = literal.value();
    if value.contains('\0') {
        return Err(syn::Error::new_spanned(
            literal,
            "database identifier contains NUL",
        ));
    }
    *name = Some(value);
    Ok(())
}

fn table_name(name: &str) -> String {
    let mut result = String::new();
    for (index, letter) in name.chars().enumerate() {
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

fn escaped(name: &str) -> String {
    name.replace('"', "\"\"")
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
    Model((&'a Model, syn::Ident), usize, bool),
    Pair(Box<[Self; 2]>),
}

impl<'a> Scope<'a> {
    pub(super) fn is_import(&self) -> bool {
        match self {
            Self::Model((model, _), ..) => model.is_import(),
            Self::Pair(pair) => pair.iter().any(Self::is_import),
            Self::Value(..) => false,
        }
    }

    pub(super) fn last_alias(&self) -> usize {
        match self {
            Self::Model(_, alias, ..) => *alias,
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

    pub(super) fn row(&self, input: Option<Dialect>) -> TokenStream {
        match self {
            Self::Value(_, ty) => quote!(#ty),
            Self::Model((_, name), _, nullable) => match input {
                Some(Dialect::Sqlite) => {
                    let view = quote::format_ident!("{name}View");
                    quote!(#view<'_>)
                }
                None if *nullable => quote!(::core::option::Option<#name>),
                _ => quote!(#name),
            },
            Self::Pair(pair) => {
                let [left, right] = pair.each_ref().map(|side| side.row(input));
                quote!((#left, #right))
            }
        }
    }

    pub(super) fn source(&self) -> String {
        match self {
            Self::Model((model, _), alias, _) if model.fields.is_empty() => {
                format!("\0{}:\0 AS q{alias}", model.table)
            }
            Self::Model((model, _), alias, _) => format!("\"{}\" AS q{alias}", model.table),
            Self::Pair(pair) => pair[0].source(),
            Self::Value(..) => unreachable!("relation"),
        }
    }

    pub(super) fn columns(&self, fields: &mut Vec<String>, qualify: bool) {
        match self {
            Self::Value(slot, _) => fields.push(format!("input.f{slot}")),
            Self::Model((model, _), alias, _) if model.fields.is_empty() => {
                fields.push(imported::columns(&model.table, *alias, qualify));
            }
            Self::Model((model, _), alias, _) => {
                fields.extend(model.columns().map(|name| column(*alias, name, qualify)));
            }
            Self::Pair(pair) => pair.iter().for_each(|side| side.columns(fields, qualify)),
        }
    }

    pub(super) fn has_cols(&self, fields: &mut slice::Iter<'_, String>) -> bool {
        match self {
            Self::Model((model, _), alias, _) if model.fields.is_empty() => {
                fields.next() == Some(&imported::columns(&model.table, *alias, true))
            }
            Self::Model((model, _), alias, _) => {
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

    pub(super) fn column(&self, field: &syn::ExprField) -> syn::Result<(usize, Column<'a>)> {
        let Self::Model((model, _), alias, _) = self else {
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
        let key = ext::name(name);
        let column =
            if let Some(((_, sql), ty)) = model.fields().find(|((name, _sql), _ty)| *name == key) {
                Column::Local(sql, ty)
            } else if model.is_import() {
                Column::Import(model, key)
            } else {
                return Err(syn::Error::new_spanned(name, "unknown model field"));
            };
        Ok((*alias, column))
    }
}

impl Model {
    fn emit(
        &mut self,
        input: &mut syn::ItemStruct,
        dialect: Dialect,
        root: &TokenStream,
        stem: &str,
        meta: TokenStream,
        mapped: bool,
    ) -> TokenStream {
        let name = &self.name;
        let view = quote::format_ident!("{name}View");
        let vis = &input.vis;
        let row = dialect.row();
        let mut names = Names::<()>::default();
        names.visit_item_struct(input);
        input.ident = names.fresh(&format!("__{stem}Record_"));
        let record = &input.ident;
        let mut generics = syn::Generics::default();
        let mut ids = Vec::with_capacity(self.fields.len());
        for field in &mut input.fields {
            let param = names.fresh("__CartelField_");
            self.types
                .push(mem::replace(&mut field.ty, syn::parse_quote!(#param)));
            generics.params.push(syn::GenericParam::Type(param.into()));
            ids.push(field.ident.clone());
        }
        let types = &self.types;
        input.generics = generics;
        input.attrs.push(syn::parse_quote!(#[doc(hidden)]));
        let mut owner = quote! {
            #vis type #name = #record<#(#types),*>;
            impl #root::sql::Table for #name { #meta }
        };
        match dialect {
            Dialect::Postgres => {
                self.metadata(input, mapped, &mut owner);
                let (views, layout) =
                    super::pg_views(root, types, quote!(#name), Some((&view, &ids)));
                owner.extend([quote! {
                    #vis type #view<'row> = #record<#(<#types as #row>::View<'row>),*>;

                    impl #row for #name {
                        type View<'row> = #view<'row>;
                        #views
                        fn decode_owned(reader: &mut #root::protocol::value::decode::RowReader<'_>)
                            -> ::core::result::Result<Self, #root::Error>
                        {
                            ::core::result::Result::Ok(Self { #(#ids: <#types as #row>::decode_owned(reader)?,)* })
                        }
                    }
                    #layout
                    impl #root::schema::retained::Retain for #name {
                        type Retained<'p, 'd: 'p> = #record<#(<#types as #root::schema::retained::Retain>::Retained<'p, 'd>),*>;
                        fn retain<'p, 'd: 'p>(reader: &mut #root::schema::retained::Reader<'_, 'p, 'd>)
                            -> ::core::result::Result<Self::Retained<'p, 'd>, #root::Error>
                        {
                            ::core::result::Result::Ok(#record { #(#ids: <#types as #root::schema::retained::Retain>::retain(reader)?,)* })
                        }
                    }
                }]);
            }
            Dialect::Sqlite => {
                let params: Vec<_> = input.generics.type_params().map(|ty| &ty.ident).collect();
                let borrowed = names.fresh(&format!("__{stem}View_"));
                let item = names.fresh("__CartelItem");
                let shape = shape(&params, &row);
                let access = input.fields.iter().map(|field| &field.vis);
                owner.extend([quote! {
                    #vis type #view<'row> = #borrowed<#(<#types as #row>::Borrowed<'row>),*>;
                    #[doc(hidden)]
                    #[derive(Clone, Copy)]
                    #vis struct #borrowed<#(#params),*> { #(#access #ids: #params,)* }
                    unsafe impl<#(#params: #row),*> #row for #record<#(#params),*> {
                        const N_COLS: usize = 0 #(+ #params::N_COLS)*;
                        type Description = #shape;
                        type Borrowed<'row> = #borrowed<#(#params::Borrowed<'row>),*>;
                        fn borrow<'row>(reader: &mut #root::row::raw::Reader<'row>)
                            -> ::core::result::Result<Self::Borrowed<'row>, #root::Error>
                        {
                            ::core::result::Result::Ok(#borrowed { #(#ids: #params::borrow(reader)?,)* })
                        }
                        fn retain<'source, 'arena, #item: ::core::marker::Copy + 'arena>(
                            value: Self::Borrowed<'source>,
                            state: &mut #root::row::raw::Retainer<'arena, #item>,
                        ) -> ::core::result::Result<Self::Borrowed<'arena>, #root::Error> {
                            ::core::result::Result::Ok(#borrowed { #(#ids: #params::retain::<#item>(value.#ids, state)?,)* })
                        }
                    }
                    impl<#(#params: #root::row::Owned),*> #root::row::Owned for #record<#(#params),*> {
                        fn try_own(value: Self::Borrowed<'_>, bytes: &mut usize) -> ::core::result::Result<Self, #root::Error> {
                            ::core::result::Result::Ok(Self { #(#ids: #params::try_own(value.#ids, bytes)?,)* })
                        }
                    }
                }]);
            }
        }
        owner
    }
}

pub(super) fn shape(fields: &[impl quote::ToTokens], row: &TokenStream) -> TokenStream {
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
