use crate::{
    backend::{self, Mode},
    dialect::{pg, sqlite},
    ext,
};
use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use std::{borrow::Cow, collections::BTreeMap, mem};
use syn::punctuated::Punctuated;
use syn::visit::Visit as _;

mod bindings;
mod compiler;
mod fields;
mod model;
mod scalar;
mod select;
mod sql;

use compiler::Compiler;
use model::{Model, Scope};

type Argument<'a> = (Cow<'a, str>, &'a syn::Ident, &'a Scope<'a>);

fn reject<T>(at: impl ToTokens, reason: &str) -> syn::Result<T> {
    Err(syn::Error::new_spanned(at, reason))
}

pub(crate) fn pg_views(
    root: &TokenStream,
    fields: &[impl ToTokens],
    target: TokenStream,
    named: Option<(&syn::Ident, &syn::Ident, &[Option<syn::Ident>])>,
) -> TokenStream {
    let decode = quote!(#root::protocol::value::decode);
    let row = quote!(#root::schema::Row);
    let plans = quote!(#decode::plans);
    let desc = model::nest(fields, Some(&row));
    let mut shape = TokenStream::new();
    let mode = match (fields, named) {
        ([_, _], None) => quote!(#plans::Pair),
        ([first, rest @ ..], Some((view, _, ids))) if rest.len() <= 1 => {
            let (parts, project) = if let [last] = rest {
                let values = [quote!(first), quote!(last)];
                let body = quote!(let (first, last) = parts; #view { #(#ids: #values,)* });
                (quote!((#first, #last)), body)
            } else {
                let body = quote!(let value = parts; #view { #(#ids: value,)* });
                (quote!(#first), body)
            };
            shape = quote! {
                impl #plans::Shape for #target {
                    type Parts = #parts;
                    fn project<'row>(parts: <Self::Parts as #row>::View<'row>) -> Self::View<'row> {
                        #project
                    }
                }
            };
            quote!(#plans::Map)
        }
        _ => quote!(()),
    };
    let (reader, storage, result, ok) = if named.is_some() {
        let result = quote!(::core::result::Result);
        let ok = quote!(#result::Ok);
        (decode.clone(), quote!(#root::schema::retained), result, ok)
    } else {
        (quote!(decode), quote!(retained), quote!(Result), quote!(Ok))
    };
    let (head, view, body, owned, store, kept, keep) = match named {
        Some((view, record, ids)) => (
            quote!(#row),
            quote!(#view<'row>),
            quote!(#view { #(#ids: <#fields as #row>::decode(reader)?,)* }),
            quote!(Self { #(#ids: <#fields as #row>::decode_owned(reader)?,)* }),
            quote!(#storage::Retain),
            quote!(#record<#(<#fields as #storage::Retain>::Retained<'p, 'd>),*>),
            quote!(#record { #(#ids: <#fields as #storage::Retain>::retain(reader)?,)* }),
        ),
        None => (
            quote!(<#(#fields: Row),*> Row),
            quote!((#(#fields::View<'row>,)*)),
            quote!((#(<#fields as #row>::decode(reader)?,)*)),
            quote!((#(#fields::decode_owned(reader)?,)*)),
            quote!(<#(#fields: retained::Retain),*> retained::Retain),
            quote!((#(#fields::Retained<'p, 'd>,)*)),
            quote!((#(#fields::retain(reader)?,)*)),
        ),
    };
    quote! {
        impl #head for #target {
            type View<'row> = #view;
            type Description = #desc;
            type Decoder = #mode;
            fn decode<'row>(reader: &mut #decode::RowReader<'row>)
                -> ::core::result::Result<Self::View<'row>, #root::Error>
            {
                ::core::result::Result::Ok(#body)
            }
            fn decode_owned(reader: &mut #reader::RowReader<'_>) -> #result<Self, #root::Error> {
                #ok(#owned)
            }
        }
        #shape
        impl #store for #target {
            type Retained<'p, 'd: 'p> = #kept;
            fn retain<'p, 'd: 'p>(reader: &mut #storage::Reader<'_, 'p, 'd>)
                -> #result<Self::Retained<'p, 'd>, #root::Error>
            {
                #ok(#keep)
            }
        }
    }
}

#[derive(Default)]
struct Models {
    entries: Vec<Model>,
    names: BTreeMap<String, (Option<syn::Visibility>, Option<usize>)>,
}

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
            Self::Sqlite => quote!(::cartel_sqlite::row::Decode),
        }
    }
}

fn catalog(
    dialect: Dialect,
    items: &mut [syn::Item],
) -> syn::Result<Option<(syn::Ident, Option<TokenStream>)>> {
    let mut catalog = None;
    for item in items {
        let syn::Item::Struct(item) = item else {
            continue;
        };
        let mut catalogs = item
            .attrs
            .extract_if(.., |attr| attr.path().is_ident("catalog"));
        let Some(attr) = catalogs.next() else {
            continue;
        };
        if catalog.is_some() || catalogs.next().is_some() {
            return reject(attr, "duplicate database catalog");
        }
        drop(catalogs);
        if !matches!(item.fields, syn::Fields::Unit)
            || !item.generics.params.is_empty()
            || item.generics.where_clause.is_some()
        {
            return reject(item, "a catalog is a concrete unit struct");
        }
        let groups = match &attr.meta {
            syn::Meta::Path(_) => None,
            syn::Meta::List(_) if matches!(dialect, Dialect::Postgres) => {
                let types = attr
                    .parse_args_with(Punctuated::<syn::Type, syn::Token![,]>::parse_terminated)?;
                Some(if types.len() == 1 && !types.trailing_punct() {
                    types.into_token_stream()
                } else {
                    ext::list(types.into_iter())
                })
            }
            syn::Meta::List(_) => Some(sqlite::schema(&attr)?),
            _ => return reject(attr, "unexpected catalog arguments"),
        };
        catalog = Some((item.ident.clone(), groups));
    }
    if matches!(dialect, Dialect::Sqlite) && catalog.is_none() {
        return Err(syn::Error::new(
            proc_macro2::Span::call_site(),
            "SQLite requires one named catalog",
        ));
    }
    Ok(catalog)
}

pub(crate) fn expand(dialect: Dialect, mut items: Vec<syn::Item>) -> syn::Result<TokenStream> {
    let catalog = catalog(dialect, &mut items)?;
    let (schema, mut groups) = match (&catalog, dialect) {
        (Some((name, _)), Dialect::Sqlite) => (name.to_token_stream(), None),
        (Some((_, None)), Dialect::Postgres) => (TokenStream::new(), Some(Vec::new())),
        _ => Default::default(),
    };
    let root = dialect.root();
    let mut models = Models::default();
    let mut decls = Vec::new();
    let Models { entries, names } = &mut models;
    for item in &mut items {
        if let syn::Item::Struct(model) = item {
            let name = ext::name(&model.ident);
            let data = Model::parse(model, dialect, &root, &name)?;
            let (vis, slot) = names.entry(name).or_default();
            *vis = Some(model.vis.clone());
            if let Some((data, row)) = data {
                decls.push(row);
                slot.get_or_insert(entries.len());
                entries.push(data);
            }
        } else if let syn::Item::Use(item) = item
            && matches!(dialect, Dialect::Postgres)
            && let Some(model) = Model::import(item)?
        {
            let (_, slot) = names.entry(ext::name(&model.name)).or_default();
            slot.get_or_insert(entries.len());
            entries.push(model);
        } else if let syn::Item::Enum(owner) = item {
            let (vis, _) = names.entry(ext::name(&owner.ident)).or_default();
            *vis = Some(owner.vis.clone());
        }
    }
    let mut queries = Vec::new();
    let mut output = TokenStream::new();
    for item in items {
        let mut block = match item {
            syn::Item::Impl(block) => block,
            syn::Item::Mod(module) => return reject(module, "database items share one module"),
            syn::Item::Const(item)
                if matches!(dialect, Dialect::Sqlite)
                    && matches!(&*item.ty, syn::Type::Path(path)
                if path.path.segments.last().is_some_and(|part| part.ident == "Entry")) =>
            {
                queries.push(sqlite::Entry {
                    path: item.expr.into_token_stream(),
                    statement: Some(item.ident),
                });
                continue;
            }
            other => {
                other.to_tokens(&mut output);
                continue;
            }
        };
        let owner = block.self_ty.as_ref();
        let id = match (&block.trait_, owner) {
            (None, syn::Type::Path(path))
                if block.generics.params.is_empty() && block.generics.where_clause.is_none() =>
            {
                path.path.get_ident()
            }
            _ => None,
        };
        let Some(id) = id else {
            block.to_tokens(&mut output);
            if let (Some(groups), Some((path, _))) = (&mut groups, block.trait_)
                && block.generics.params.is_empty()
                && path
                    .segments
                    .last()
                    .is_some_and(|segment| segment.ident == "QueryGroup")
            {
                groups.push(*block.self_ty);
            }
            continue;
        };
        let stem = ext::name(id);
        let (declared, slot) = models.names.get(&stem).unwrap_or(&(None, None));
        let group = (*slot, id);
        let mut emitted = Vec::new();
        let mut methods = TokenStream::new();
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
            let mut checks = TokenStream::new();
            let mut code = if let Some(index) = literal {
                let mode = fun.attrs.remove(index).parse_args_with(Mode::parse)?;
                backend::Query::parse(&mut fun, mode, dialect, &root, id)?
            } else {
                match Compiler::compile(&models, group, dialect, &root, &mut fun, &mut checks) {
                    Ok(Some(query)) => query,
                    Ok(None) => {
                        block.items.push(syn::ImplItem::Fn(fun));
                        continue;
                    }
                    Err(error) => {
                        emit_checks(&mut decls, checks);
                        decls.push(error.into_compile_error());
                        continue;
                    }
                }
            };
            let method = ext::name(&fun.sig.ident);
            let marker = query_name(&stem, &method, fun.sig.ident.span());
            code.params.references(&mut checks);
            emit_checks(&mut decls, checks);
            code.params.names.visit_type(owner);
            code.params.names.visit_ident(&marker);
            let vis = if matches!(&fun.vis, syn::Visibility::Public(_)) {
                declared.as_ref().unwrap_or(&fun.vis)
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
                    let stmt = format!("{stem}.{method}");
                    decls.push(pg::emit_query(
                        code,
                        &stmt,
                        &marker,
                        &fun,
                        vis,
                        &pg_slot,
                        &mut methods,
                    )?);
                    emitted.push(marker);
                }
                Dialect::Sqlite => {
                    decls.push(sqlite::emit_query(
                        code,
                        &marker,
                        &fun,
                        vis,
                        &schema,
                        queries.len(),
                        &mut methods,
                    )?);
                    queries.push(sqlite::Entry {
                        path: quote!(#marker::ENTRY),
                        statement: None,
                    });
                }
            }
        }
        block.to_tokens(&mut output);
        if !methods.is_empty() {
            decls.push(quote!(impl #owner { #methods }));
        }
        if !emitted.is_empty() {
            let list = ext::list(emitted.iter());
            decls.push(quote! {
                impl ::cartel_pg::schema::QueryGroup for #owner {
                    type Items = #list;
                }
            });
            if let Some(groups) = &mut groups {
                groups.push(*block.self_ty);
            }
        }
    }
    if let Some((name, args)) = catalog {
        decls.push(match dialect {
            Dialect::Postgres => {
                let groups = args.unwrap_or_else(|| ext::list(groups.into_iter().flatten()));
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
            Dialect::Sqlite => sqlite::catalogue(&name, &queries, args.unwrap_or_default()),
        });
    }
    output.extend(decls);
    Ok(output)
}

fn emit_checks(output: &mut Vec<TokenStream>, checks: TokenStream) {
    if !checks.is_empty() {
        output.push(quote!(const _: () = { #checks };));
    }
}

fn first(block: &syn::Block) -> Option<&syn::Ident> {
    let mut expr = match block.stmts.as_slice() {
        [syn::Stmt::Expr(expr, None)] => expr,
        [syn::Stmt::Local(local), ..] => match &*local.init.as_ref()?.expr {
            syn::Expr::MethodCall(call) if call.method == "cte" => &call.receiver,
            _ => return None,
        },
        _ => return None,
    };
    loop {
        match expr {
            syn::Expr::MethodCall(call) => expr = &call.receiver,
            syn::Expr::Call(call) if let syn::Expr::Path(path) = &*call.func => {
                return Some(&path.path.segments.get(0)?.ident);
            }
            _ => return None,
        }
    }
}

fn query_name(owner: &str, method: &str, span: proc_macro2::Span) -> syn::Ident {
    let mut name = owner.to_owned();
    for word in method.split('_') {
        let mut letters = word.chars();
        if let Some(first) = letters.next() {
            name.extend(first.to_uppercase());
            name.extend(letters);
        }
    }
    syn::Ident::new(&name, span)
}

fn one<'a, T, P>(args: &'a Punctuated<T, P>, at: &impl ToTokens) -> syn::Result<&'a T> {
    match args.len() {
        1 => Ok(&args[0]),
        _ => Err(syn::Error::new_spanned(at, "expected one argument")),
    }
}
