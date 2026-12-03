use crate::{
    backend::{self, Mode},
    dialect::{pg, row, sqlite},
};
use proc_macro2::TokenStream;
use quote::quote;
use std::{collections::BTreeMap, mem};

mod compiler;
use compiler::{Compiler, Model};

#[derive(Clone, Copy)]
pub(crate) enum Dialect {
    Postgres,
    Sqlite,
}

impl Dialect {
    fn root(self) -> syn::Path {
        match self {
            Self::Postgres => syn::parse_quote!(::cartel_pg),
            Self::Sqlite => syn::parse_quote!(::cartel_sqlite),
        }
    }
}

pub(crate) fn expand(dialect: Dialect, mut items: Vec<syn::Item>) -> syn::Result<TokenStream> {
    let mut catalog = None;
    for item in &mut items {
        let syn::Item::Struct(item) = item else {
            continue;
        };
        let Some(index) = item
            .attrs
            .iter()
            .position(|attr| attr.path().is_ident("catalog"))
        else {
            continue;
        };
        let attr = item.attrs.remove(index);
        if catalog.is_some()
            || item
                .attrs
                .iter()
                .any(|attr| attr.path().is_ident("catalog"))
        {
            return Err(syn::Error::new_spanned(attr, "duplicate database catalog"));
        }
        if !matches!(item.fields, syn::Fields::Unit)
            || !item.generics.params.is_empty()
            || item.generics.where_clause.is_some()
        {
            return Err(syn::Error::new_spanned(
                item,
                "a catalog is a concrete unit struct",
            ));
        }
        let groups = match &attr.meta {
            syn::Meta::Path(_) => None,
            syn::Meta::List(_) if matches!(dialect, Dialect::Postgres) => {
                Some(attr.parse_args::<syn::Type>()?)
            }
            _ => {
                return Err(syn::Error::new_spanned(
                    attr,
                    "unexpected catalog arguments",
                ));
            }
        };
        catalog = Some((item.ident.clone(), groups));
    }
    if matches!(dialect, Dialect::Sqlite) && catalog.is_none() {
        return Err(syn::Error::new(
            proc_macro2::Span::call_site(),
            "SQLite requires one named catalog",
        ));
    }
    let name = catalog
        .as_ref()
        .map(|(name, _)| quote!(#name))
        .unwrap_or_default();
    let (body, groups, queries) = contents(dialect, items, &name)?;
    let decl = match (dialect, catalog) {
        (Dialect::Postgres, Some((name, explicit))) => {
            let groups = match explicit {
                Some(groups) => quote!(#groups),
                None => groups
                    .iter()
                    .rev()
                    .fold(quote!(()), |tail, group| quote!((#group, #tail))),
            };
            quote! {
                impl ::cartel_pg::schema::QuerySet for #name {
                    type Groups = #groups;
                    const PREPARE: ::cartel_pg::schema::Prepare<Self> =
                        ::cartel_pg::schema::Prepare::<Self>::fixed::<
                            { ::cartel_pg::schema::Prepare::<Self>::size() },
                            { ::cartel_pg::schema::Prepare::<Self>::QUERIES },
                        >();
                }
            }
        }
        (Dialect::Sqlite, Some((name, _))) => sqlite::catalogue(&name, &queries),
        (_, None) => TokenStream::new(),
    };
    Ok(quote!(#body #decl))
}

fn contents(
    dialect: Dialect,
    mut items: Vec<syn::Item>,
    schema: &TokenStream,
) -> syn::Result<(TokenStream, Vec<syn::Type>, Vec<sqlite::Entry>)> {
    let root = dialect.root();
    let mut slot = 0;
    let mut models = Vec::new();
    let mut rows = Vec::new();
    let mut access = BTreeMap::new();
    for item in &mut items {
        if let syn::Item::Struct(model) = item {
            access.insert(model.ident.to_string(), model.vis.clone());
            if let Some(data) = Model::parse(model)? {
                rows.push(row::emit(model, dialect)?);
                models.push(data);
                if matches!(dialect, Dialect::Sqlite) {
                    model.fields = syn::Fields::Unit;
                    model.semi_token = Some(Default::default());
                }
            }
        } else if let syn::Item::Enum(owner) = item {
            access.insert(owner.ident.to_string(), owner.vis.clone());
        }
    }
    let mut queries = Vec::new();
    let mut groups = Vec::new();
    let mut impls = TokenStream::new();
    let mut output = Vec::new();
    let mut used = BTreeMap::new();
    for item in items {
        if let syn::Item::Mod(module) = &item {
            return Err(syn::Error::new_spanned(
                module,
                "database items share one module",
            ));
        }
        if let syn::Item::Const(constant) = &item
            && matches!(dialect, Dialect::Sqlite)
            && matches!(constant.ty.as_ref(), syn::Type::Path(path)
                if path.path.segments.last().is_some_and(|part| part.ident == "Entry"))
        {
            let name = &constant.ident;
            let value = &constant.expr;
            queries.push(sqlite::Entry {
                path: quote!(#value),
                statement: Some((name.clone(), slot)),
            });
            slot += 1;
            continue;
        }
        let syn::Item::Impl(mut block) = item else {
            output.push(quote!(#item));
            continue;
        };
        if let Some((path, _)) = &block.trait_ {
            if path
                .segments
                .last()
                .is_some_and(|segment| segment.ident == "QueryGroup")
                && block.generics.params.is_empty()
            {
                groups.push(*block.self_ty.clone());
            }
            output.push(quote!(#block));
            continue;
        }
        if !block.generics.params.is_empty() || block.generics.where_clause.is_some() {
            output.push(quote!(#block));
            continue;
        }
        let owner = *block.self_ty.clone();
        let syn::Type::Path(path) = &owner else {
            output.push(quote!(#block));
            continue;
        };
        let Some(id) = path.path.get_ident() else {
            output.push(quote!(#block));
            continue;
        };
        let mut emitted = Vec::new();
        let mut keep = Vec::new();
        for item in mem::take(&mut block.items) {
            let syn::ImplItem::Fn(mut fun) = item else {
                keep.push(item);
                continue;
            };
            let literal = fun
                .attrs
                .iter()
                .position(|attr| attr.path().is_ident("query"));
            if literal.is_none() && !is_typed(&fun.block, &models, id) {
                keep.push(syn::ImplItem::Fn(fun));
                continue;
            }
            let method = fun.sig.ident.clone();
            let code = if let Some(index) = literal {
                let mode = fun.attrs.remove(index).parse_args::<Mode>()?;
                backend::Query::parse(fun.sig, &fun.attrs, fun.block, mode, &root, &owner)?
            } else {
                Compiler::compile(
                    &models,
                    &owner,
                    root.clone(),
                    fun.sig,
                    &fun.attrs,
                    fun.block,
                )?
            };
            for model in &code.models {
                used.insert(model.to_string(), ());
            }
            let marker = query_name(id, &method);
            let vis = if matches!(&fun.vis, syn::Visibility::Public(_)) {
                access.get(&id.to_string()).unwrap_or(&fun.vis).clone()
            } else {
                fun.vis.clone()
            };
            impls.extend(match dialect {
                Dialect::Postgres => pg::emit_query(
                    pg::GroupQuery {
                        compiled: code,
                        group_ty: owner.clone(),
                        group_ident: id.clone(),
                        marker: marker.clone(),
                        method,
                        vis: fun.vis,
                        query_vis: vis,
                    },
                    &fun.attrs,
                    emitted.len(),
                )?,
                Dialect::Sqlite => sqlite::emit_query(
                    code, &owner, &marker, &method, &fun.vis, &vis, &fun.attrs, schema, slot,
                )?,
            });
            slot += 1;
            if matches!(dialect, Dialect::Sqlite) {
                queries.push(sqlite::Entry {
                    path: quote!(#marker::ENTRY),
                    statement: None,
                });
            }
            emitted.push(marker);
        }
        block.items = keep;
        output.push(quote!(#block));
        if !emitted.is_empty() && matches!(dialect, Dialect::Postgres) {
            let list = emitted
                .iter()
                .rev()
                .fold(quote!(()), |tail, query| quote!((#query, #tail)));
            impls.extend(quote! {
                impl ::cartel_pg::schema::QueryGroup for #owner {
                    type Items = #list;
                }
            });
            groups.push(owner);
        }
    }
    for model in &models {
        if used.contains_key(&model.name.to_string()) {
            impls.extend(fields(model, &root, dialect));
        }
    }
    Ok((quote!(#(#output)* #(#rows)* #impls), groups, queries))
}

fn is_typed(block: &syn::Block, models: &[Model], owner: &syn::Ident) -> bool {
    let [syn::Stmt::Expr(expr, None)] = block.stmts.as_slice() else {
        return false;
    };
    let mut expr = expr;
    while let syn::Expr::MethodCall(call) = expr {
        expr = &call.receiver;
    }
    let syn::Expr::Call(call) = expr else {
        return false;
    };
    let syn::Expr::Path(path) = call.func.as_ref() else {
        return false;
    };
    let Some(first) = path.path.segments.first() else {
        return false;
    };
    if first.ident == "Self" {
        models.iter().any(|model| model.name == *owner)
    } else {
        models.iter().any(|model| model.name == first.ident)
    }
}

fn query_name(owner: &syn::Ident, method: &syn::Ident) -> syn::Ident {
    let mut name = crate::ext::name(owner);
    for word in crate::ext::name(method).split('_') {
        let mut letters = word.chars();
        if let Some(first) = letters.next() {
            name.extend(first.to_uppercase());
            name.extend(letters);
        }
    }
    syn::Ident::new(&name, method.span())
}

fn fields(model: &Model, root: &syn::Path, dialect: Dialect) -> TokenStream {
    let name = &model.name;
    let vis = &model.vis;
    let fields = quote::format_ident!("{name}Fields");
    let row = match dialect {
        Dialect::Postgres => quote!(#root::schema::Row),
        Dialect::Sqlite => quote!(#root::row::raw::Decode),
    };
    let decls = model.fields.iter().map(|(id, ty, _, vis)| {
        quote! {
            #vis #id: #root::sql::Column<#ty, <#ty as #row>::Description>
        }
    });
    let values = model.fields.iter().map(|(id, _, _, _)| {
        quote! {
            #id: #root::sql::Column::VALUE
        }
    });
    quote! {
        #[derive(Clone, Copy)]
        #vis struct #fields { #(#decls,)* }
        impl #root::sql::Projection for #fields {
            type Shape = <#name as #row>::Description;
        }
        impl #root::sql::Fields for #fields {
            const VALUE: Self = Self { #(#values,)* };
        }
        impl #root::sql::Table for #name {
            type Fields = #fields;
        }
    }
}
