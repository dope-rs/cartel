use proc_macro2::TokenStream;
use quote::quote;

pub(super) struct Model {
    pub(super) name: syn::Ident,
    table: String,
    fields: Vec<(syn::Ident, syn::Type, String)>,
}

impl Model {
    pub(super) fn parse(item: &mut syn::ItemStruct) -> syn::Result<Option<Self>> {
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
        Ok(Some(Self {
            name: item.ident.clone(),
            table,
            fields: columns,
        }))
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
    Pair(Box<Self>, Box<Self>),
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
            Self::Pair(left, _) => left.source(),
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
            Self::Pair(left, right) => {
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
