use crate::backend::Mode;
use crate::{backend, dialect};
use proc_macro2::TokenStream;
use quote::quote;
use std::collections::BTreeMap;

pub(crate) mod expression;
use expression::{Compiler, Model};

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

pub(crate) fn expand(
    dialect: Dialect,
    attrs: TokenStream,
    mut module: syn::ItemMod,
) -> syn::Result<TokenStream> {
    if !attrs.is_empty() {
        return Err(syn::Error::new_spanned(
            attrs,
            "database takes an inline Rust module",
        ));
    }
    let Some((_, mut items)) = module.content.take() else {
        return Err(syn::Error::new_spanned(
            module,
            "database declarations are inline Rust items",
        ));
    };
    let mut explicit = None;
    if matches!(dialect, Dialect::Postgres) {
        for item in items.extract_if(
            ..,
            |item| matches!(item, syn::Item::Type(item) if item.ident == "Groups"),
        ) {
            if let syn::Item::Type(item) = item {
                if explicit.is_some() {
                    return Err(syn::Error::new_spanned(
                        item,
                        "duplicate Groups declaration",
                    ));
                }
                explicit = Some(item);
            }
        }
    }
    let (body, groups, queries, visibilities) = contents(dialect, items, 0, &mut 0)?;
    let catalogue = match dialect {
        Dialect::Postgres if !groups.is_empty() || explicit.is_some() => {
            let (visibility, declaration) = if let Some(mut group) = explicit {
                let visibility = std::mem::replace(&mut group.vis, syn::Visibility::Inherited);
                (visibility, quote!(#group))
            } else {
                let visibility = groups
                    .iter()
                    .try_fold(syn::parse_quote!(pub), |scope: syn::Visibility, group| {
                        let syn::Type::Path(path) = group else {
                            return None;
                        };
                        let declaration = visibilities.get(&path.path.get_ident()?.to_string())?;
                        if matches!(declaration, syn::Visibility::Public(_))
                            || scope == *declaration
                        {
                            Some(scope)
                        } else if matches!(scope, syn::Visibility::Public(_)) {
                            Some(declaration.clone())
                        } else {
                            None
                        }
                    })
                    .unwrap_or_else(|| syn::parse_quote!(pub));
                let list = groups
                    .iter()
                    .rev()
                    .fold(quote!(()), |tail, group| quote!((#group, #tail)));
                (visibility, quote!(type Groups = #list;))
            };
            quote! {
                #visibility struct Schema;
                impl ::cartel_pg::schema::QuerySet for Schema {
                    #declaration
                    const PREPARE: ::cartel_pg::schema::Prepare<Self> =
                        ::cartel_pg::schema::Prepare::<Self>::fixed::<
                            { ::cartel_pg::schema::Prepare::<Self>::size() },
                            { ::cartel_pg::schema::Prepare::<Self>::QUERIES },
                        >();
                }
            }
        }
        Dialect::Sqlite => dialect::sqlite::catalogue(&queries),
        _ => TokenStream::new(),
    };
    let attrs = &module.attrs;
    let vis = &module.vis;
    let name = &module.ident;
    Ok(quote! {
        #(#attrs)*
        #vis mod #name {
            #body
            #catalogue
        }
    })
}

fn contents(
    dialect: Dialect,
    mut items: Vec<syn::Item>,
    depth: usize,
    slot: &mut usize,
) -> syn::Result<(
    TokenStream,
    Vec<syn::Type>,
    Vec<dialect::sqlite::Entry>,
    BTreeMap<String, syn::Visibility>,
)> {
    let root = dialect.root();
    let mut models = Vec::new();
    let mut rows = Vec::new();
    let mut visibilities = BTreeMap::new();
    for item in &mut items {
        if let syn::Item::Struct(model) = item {
            visibilities.insert(model.ident.to_string(), model.vis.clone());
            if let Some(data) = Model::parse(model)? {
                rows.push(dialect::row::emit(model, dialect)?);
                models.push(data);
                if matches!(dialect, Dialect::Sqlite) {
                    model.fields = syn::Fields::Unit;
                    model.semi_token = Some(Default::default());
                }
            }
        } else if let syn::Item::Enum(owner) = item {
            visibilities.insert(owner.ident.to_string(), owner.vis.clone());
        }
    }
    let schema: syn::Path = syn::parse2({
        let parents = (0..depth).map(|_| quote!(super::));
        quote!(#(#parents)*Schema)
    })?;
    let mut queries = Vec::new();
    let mut groups = Vec::new();
    let mut generated = TokenStream::new();
    let mut output = Vec::new();
    let mut used_models = BTreeMap::new();
    for item in items {
        if let syn::Item::Mod(mut nested) = item {
            if let Some((_, inner)) = nested.content.take() {
                let (body, nested_groups, nested_queries, _) =
                    contents(dialect, inner, depth + 1, slot)?;
                let name = &nested.ident;
                groups.extend(
                    nested_groups
                        .iter()
                        .map(|group| syn::parse_quote!(#name::#group)),
                );
                queries.extend(nested_queries.into_iter().map(|entry| {
                    let dialect::sqlite::Entry { path, statement } = entry;
                    dialect::sqlite::Entry {
                        path: quote!(#name::#path),
                        statement,
                    }
                }));
                let attrs = &nested.attrs;
                let vis = &nested.vis;
                output.push(quote!(#(#attrs)* #vis mod #name { #body }));
            } else {
                output.push(quote!(#nested));
            }
            continue;
        }
        if let syn::Item::Const(constant) = &item
            && matches!(dialect, Dialect::Sqlite)
            && matches!(constant.ty.as_ref(), syn::Type::Path(path)
                if path.path.segments.last().is_some_and(|part| part.ident == "Entry"))
        {
            let name = &constant.ident;
            queries.push(dialect::sqlite::Entry {
                path: quote!(#name),
                statement: Some((name.clone(), *slot)),
            });
            *slot += 1;
            output.push(quote!(#item));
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
        let Some(owner_name) = path.path.get_ident() else {
            output.push(quote!(#block));
            continue;
        };
        let mut emitted = Vec::new();
        let mut keep = Vec::new();
        for item in std::mem::take(&mut block.items) {
            let syn::ImplItem::Fn(mut fun) = item else {
                keep.push(item);
                continue;
            };
            let literal = fun
                .attrs
                .iter()
                .position(|attr| attr.path().is_ident("query"));
            if literal.is_none() && !typed_body(&fun.block, &models, owner_name) {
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
                used_models.insert(model.to_string(), ());
            }
            let marker = query_name(owner_name, &method);
            let query_vis = if matches!(&fun.vis, syn::Visibility::Public(_)) {
                visibilities
                    .get(&owner_name.to_string())
                    .unwrap_or(&fun.vis)
                    .clone()
            } else {
                fun.vis.clone()
            };
            generated.extend(match dialect {
                Dialect::Postgres => dialect::pg::emit_query(
                    dialect::pg::GroupQuery {
                        compiled: code,
                        group_ty: owner.clone(),
                        group_ident: owner_name.clone(),
                        marker: marker.clone(),
                        method,
                        vis: fun.vis,
                        query_vis,
                    },
                    &fun.attrs,
                    emitted.len(),
                )?,
                Dialect::Sqlite => dialect::sqlite::emit_query(
                    code, &owner, &marker, &method, &fun.vis, &query_vis, &fun.attrs, &schema,
                    *slot,
                )?,
            });
            *slot += 1;
            if matches!(dialect, Dialect::Sqlite) {
                queries.push(dialect::sqlite::Entry {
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
            generated.extend(quote! {
                impl ::cartel_pg::schema::QueryGroup for #owner {
                    type Items = #list;
                }
            });
            groups.push(owner);
        }
    }
    for model in &models {
        if used_models.contains_key(&model.name.to_string()) {
            generated.extend(fields(model, &root, dialect));
        }
    }
    Ok((
        quote!(#(#output)* #(#rows)* #generated),
        groups,
        queries,
        visibilities,
    ))
}

fn typed_body(block: &syn::Block, models: &[Model], owner: &syn::Ident) -> bool {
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
    let declarations = model.fields.iter().map(|(id, ty, _, vis)| {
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
        #vis struct #fields { #(#declarations,)* }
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
