use crate::{
    backend::{self, Mode},
    dialect::{pg, sqlite},
};
use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use std::{collections::BTreeMap, mem};
use syn::punctuated::Punctuated;
use syn::visit::Visit as _;

mod bindings;
mod compiler;
mod fields;
mod model;
mod scalar;
mod select;

use compiler::Compiler;
use model::{Model, Scope};

type Argument<'a> = (syn::Ident, &'a Scope<'a>);

#[derive(Clone, Copy)]
pub(crate) enum Dialect {
    Postgres,
    Sqlite,
}

impl Dialect {
    fn root(self) -> TokenStream {
        match self {
            Self::Postgres => quote!(::cartel_pg),
            Self::Sqlite => quote!(::cartel_sqlite),
        }
    }
    pub(crate) fn row(self) -> TokenStream {
        match self {
            Self::Postgres => quote!(::cartel_pg::schema::Row),
            Self::Sqlite => quote!(::cartel_sqlite::row::raw::Decode),
        }
    }
}

pub(crate) fn expand(dialect: Dialect, mut items: Vec<syn::Item>) -> syn::Result<TokenStream> {
    let mut catalog = None;
    let mut schema = TokenStream::new();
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
            syn::Meta::List(_) => {
                schema = sqlite::schema(&attr)?;
                None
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
        .map(|catalog| catalog.0.to_token_stream())
        .unwrap_or_default();
    let (mut body, groups, queries) = contents(dialect, items, &name)?;
    body.extend(match (dialect, catalog) {
        (Dialect::Postgres, Some((name, explicit))) => {
            let groups = match explicit {
                Some(groups) => quote!(#groups),
                None => crate::ext::list(groups.iter()),
            };
            quote! {
                impl ::cartel_pg::schema::QuerySet for #name {
                    type Groups = #groups;
                    const PREPARE: ::cartel_pg::schema::Prepare<'_, Self> =
                        ::cartel_pg::schema::Prepare::<Self>::fixed::<
                            { ::cartel_pg::schema::Prepare::<Self>::size() },
                            { ::cartel_pg::schema::Prepare::<Self>::QUERIES },
                        >();
                }
            }
        }
        (Dialect::Sqlite, Some((name, _))) => sqlite::catalogue(&name, &queries, schema),
        (_, None) => TokenStream::new(),
    });
    Ok(body)
}

fn contents(
    dialect: Dialect,
    mut items: Vec<syn::Item>,
    schema: &TokenStream,
) -> syn::Result<(TokenStream, Vec<syn::Type>, Vec<sqlite::Entry>)> {
    let root = dialect.root();
    let mut models = Vec::new();
    let mut rows = TokenStream::new();
    let mut access = BTreeMap::new();
    for item in &mut items {
        if let syn::Item::Struct(model) = item {
            access.insert(model.ident.to_string(), model.vis.clone());
            if let Some((data, row)) = Model::parse(model, dialect)? {
                rows.extend(row);
                models.push(data);
            }
        } else if let syn::Item::Enum(owner) = item {
            access.insert(owner.ident.to_string(), owner.vis.clone());
        }
    }
    let mut queries = Vec::new();
    let mut groups = Vec::new();
    let mut impls = TokenStream::new();
    let mut output = TokenStream::new();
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
                statement: Some(name.clone()),
            });
            continue;
        }
        let syn::Item::Impl(mut block) = item else {
            item.to_tokens(&mut output);
            continue;
        };
        if let Some((path, _)) = &block.trait_ {
            block.to_tokens(&mut output);
            if path
                .segments
                .last()
                .is_some_and(|segment| segment.ident == "QueryGroup")
                && block.generics.params.is_empty()
            {
                groups.push(*block.self_ty);
            }
            continue;
        }
        let owner = block.self_ty.as_ref();
        let id = match owner {
            syn::Type::Path(path)
                if block.generics.params.is_empty() && block.generics.where_clause.is_none() =>
            {
                path.path.get_ident()
            }
            _ => None,
        };
        let Some(id) = id else {
            block.to_tokens(&mut output);
            continue;
        };
        let mut emitted = Vec::new();
        let mut pg_slot = TokenStream::new();
        for item in mem::take(&mut block.items) {
            let syn::ImplItem::Fn(mut fun) = item else {
                block.items.push(item);
                continue;
            };
            let literal = fun
                .attrs
                .iter()
                .position(|attr| attr.path().is_ident("query"));
            if literal.is_none() && !is_typed(&fun.block, &models, id) {
                block.items.push(syn::ImplItem::Fn(fun));
                continue;
            }
            let mut code = if let Some(index) = literal {
                let mode = fun.attrs.remove(index).parse_args::<Mode>()?;
                backend::Query::parse(&mut fun, mode, &root, id)?
            } else {
                match Compiler::compile(&models, id, dialect, &root, &mut fun, &mut impls) {
                    Ok(query) => query,
                    Err(error) => {
                        impls.extend(error.into_compile_error());
                        continue;
                    }
                }
            };
            let marker = query_name(id, &fun.sig.ident);
            code.names.visit_type(owner);
            code.names.visit_ident(&marker);
            let vis = if matches!(&fun.vis, syn::Visibility::Public(_)) {
                access.get(&id.to_string()).unwrap_or(&fun.vis)
            } else {
                &fun.vis
            };
            match dialect {
                Dialect::Postgres => {
                    pg_slot = if emitted.is_empty() {
                        quote!(())
                    } else {
                        quote!((#pg_slot,))
                    };
                    impls.extend(pg::emit_query(
                        code, owner, id, &marker, &fun, vis, &pg_slot,
                    )?);
                    emitted.push(marker);
                }
                Dialect::Sqlite => {
                    impls.extend(sqlite::emit_query(
                        code,
                        owner,
                        &marker,
                        &fun,
                        vis,
                        schema,
                        queries.len(),
                    )?);
                    queries.push(sqlite::Entry {
                        path: quote!(#marker::ENTRY),
                        statement: None,
                    });
                }
            }
        }
        block.to_tokens(&mut output);
        if !emitted.is_empty() {
            let list = crate::ext::list(emitted.iter());
            impls.extend(quote! {
                impl ::cartel_pg::schema::QueryGroup for #owner {
                    type Items = #list;
                }
            });
            groups.push(*block.self_ty);
        }
    }
    output.extend([rows, impls]);
    Ok((output, groups, queries))
}

fn is_typed(block: &syn::Block, models: &[Model], owner: &syn::Ident) -> bool {
    let mut expr = match block.stmts.as_slice() {
        [syn::Stmt::Expr(expr, None)] => expr,
        [syn::Stmt::Local(local), ..]
            if let Some(init) = &local.init
                && matches!(&*init.expr, syn::Expr::MethodCall(call) if call.method == "cte") =>
        {
            &*init.expr
        }
        _ => return false,
    };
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

fn one<'a, T, P>(args: &'a Punctuated<T, P>, at: &impl ToTokens) -> syn::Result<&'a T> {
    match (args.first(), args.len()) {
        (Some(arg), 1) => Ok(arg),
        _ => Err(syn::Error::new_spanned(at, "expected one argument")),
    }
}
