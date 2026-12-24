use crate::{backend, ext};
use syn::parse;

fn column(args: parse::ParseStream<'_>) -> syn::Result<(bool, syn::LitStr)> {
    use syn::Ident;
    if args.peek(syn::LitStr) {
        return Ok((false, args.parse()?));
    }
    let id = args.parse::<Ident>()?;
    if id != "prefix" {
        return ext::reject(id, "expected a column name or prefix");
    }
    args.parse::<syn::Token![=]>()?;
    let name = args.parse()?;
    args.parse::<Option<syn::Token![,]>>()?;
    Ok((true, name))
}

pub(crate) fn derive(
    tokens: proc_macro::TokenStream,
    group: bool,
    dialect: backend::Dialect,
) -> syn::Result<proc_macro2::TokenStream> {
    use crate::{
        database::{is_plain, sql::Sql},
        rows::tree,
        sig::Names,
    };
    use proc_macro2::Span;
    use std::collections::BTreeMap;
    use syn::{ItemStruct, visit::Visit as _};
    let input: ItemStruct = parse(tokens)?;
    let mut names = Names::EMPTY;
    names.visit_item_struct(&input);
    let syn::Fields::Named(fields) = &input.fields else {
        return ext::reject(input, "a table requires named fields");
    };
    if !is_plain(&input.generics) {
        return ext::reject(&input.generics, "database models are concrete");
    }
    let mut table = None;
    let vis = &input.vis;
    let name = &input.ident;
    let mut shape = proc_macro2::TokenStream::new();
    let mut stored = BTreeMap::new();
    for attr in &input.attrs {
        if attr.path().is_ident("table") {
            rename(&mut table, attr.parse_args()?)?;
        } else if attr.path().is_ident("column") {
            use syn::{PatType, punctuated::Punctuated};
            let columns =
                attr.parse_args_with(Punctuated::<PatType, syn::Token![,]>::parse_terminated)?;
            if columns.is_empty() || group {
                return ext::reject(attr, "expected column: Type on a table");
            }
            for pair in columns.into_pairs() {
                use crate::ext::plain;
                let item = pair.into_value();
                let ([], Some(id)) = (item.attrs.as_slice(), plain(&item.pat)) else {
                    return ext::reject(&item.pat, "expected a column name");
                };
                names.visit_ident(id);
                let key = ext::name(id);
                let sql = format!("\"{key}\"");
                shape.extend(quote::quote!(#vis #item,));
                if stored.insert(key, (sql, *item.ty, id.clone())).is_some() {
                    return ext::reject(id, "duplicate column name");
                }
            }
        }
    }
    let count = fields.named.len();
    if count == 0 || count > i16::MAX as usize {
        return ext::reject(&fields.named, "a model has 1 to 32767 fields");
    }
    let mut ids = Vec::with_capacity(count);
    let mut types = Vec::with_capacity(count);
    let mut access = Vec::with_capacity(count);
    let [mut layouts, mut members, mut slots, mut owner]: [proc_macro2::TokenStream; 4] =
        Default::default();
    let mut mapped = BTreeMap::new();
    let mut values = Sql::EMPTY;
    let mut args = Vec::with_capacity(count);
    let mut listed = Vec::with_capacity(count + stored.len());
    let mut nested = false;
    for (i, field) in fields.named.iter().enumerate() {
        let Some(id) = &field.ident else {
            return ext::reject(field, "expected a named model field");
        };
        let mut label = None;
        let mut prefix = false;
        for attr in &field.attrs {
            if attr.path().is_ident("column") {
                let (grouped, value) = attr.parse_args_with(column)?;
                rename(&mut label, value)?;
                prefix = grouped;
            }
        }
        let ty = &field.ty;
        let fieldvis = &field.vis;
        ids.push(id);
        types.push(ty);
        access.push(fieldvis);
        let rust = ext::name(id);
        if stored.contains_key(&rust) {
            return ext::reject(id, "duplicate column name");
        }
        let column = match label {
            Some(label) => escaped(&label),
            None => rust,
        };
        if !stored.is_empty() {
            let mut copy = id.clone();
            copy.set_span(Span::mixed_site().located_at(id.span()));
            shape.extend(quote::quote!(#fieldvis #copy: #ty,));
        }
        if prefix {
            if group || column.is_empty() {
                return ext::reject(field, "expected a nonempty column group prefix");
            }
            nested = true;
            layouts.extend(quote::quote!((#column, <#ty>::NAMES),));
            continue;
        }
        if group {
            layouts.extend(quote::quote!(#column,));
            continue;
        }
        args.push((quote::quote!(&'a #ty), quote::quote!(&self.#id)));
        values += if i == 0 { "" } else { "," };
        values += Sql::param(dialect, i);
        layouts.extend(quote::quote!(("", &[#column]),));
        let sql = format!("\"{column}\"");
        let first = *mapped.entry(column).or_insert(i);
        let start = quote::quote!(Some(Self::COLUMNS.start::<#first>()));
        listed.push((i, id, ty, sql, start));
    }
    let view = names.fresh("View");
    let read = quote::quote!(#dialect::row::Read);
    let result = quote::quote!(::core::result::Result);
    let cause = quote::quote!(#dialect::value::Cause);
    let stem = ext::name(name);
    let table = table.unwrap_or_else(|| {
        let mut table = snake(&stem);
        if !table.ends_with('s') {
            table.push('s');
        }
        table
    });
    let order = ids.iter().map(|id| ext::name(id));
    let marks = (0..count).map(|i| {
        use quote::format_ident;
        format_ident!("part{i}", span = Span::mixed_site())
    });
    let marks = marks.collect::<Vec<_>>();
    let pairs = types
        .iter()
        .zip(&marks)
        .map(|(ty, mark)| (quote::quote!(<#ty as #read>::Parts), quote::quote!(#mark)));
    let (parts, pattern) = tree(pairs.collect());
    let (own, inline) = if dialect.is_pg() {
        use crate::backend::postgres::lent;
        let seen = names.fresh("Lent");
        owner.extend(lent((vis, name, &seen), &types, (&marks, &pattern)));
        (
            quote::quote!(
                type Lent = Self;
            ),
            None,
        )
    } else {
        use crate::backend::sqlite::model;
        let model = (!group).then(|| model(&stem, &table, &layouts));
        let own = model.unwrap_or_default();
        (own, Some(quote::quote!(#[inline(always)])))
    };
    owner.extend(quote::quote! {
        #[derive(Clone, Copy)]
        #vis struct #view<'l> { #(#access #ids: <#types as #read>::View<'l>,)* }
        impl #read for #name {
            type View<'l> = #view<'l>;
            type Own = Self;
            type Parts = #parts;
            #own
            #inline
            fn view(#pattern: <Self::Parts as #dialect::row::Part>::View<'_>) -> #view<'_> {
                #view { #(#ids: <#types as #read>::view(#marks),)* }
            }
            fn own(view: #view<'_>) -> #result<Self, #cause> {
                #result::Ok(Self { #(#ids: <#types as #read>::own(view.#ids)?,)* })
            }
        }
        impl<'s, 'l> #dialect::o3::data::bytes::write::Record for &'s #view<'l> {
            type Shape = #name;
            type Fields = (#(&'s <#types as #read>::View<'l>,)*);
            fn fields(self) -> Self::Fields { (#(&self.#ids,)*) }
        }
        impl #name {
            #[doc(hidden)]
            #vis const ORDER: &'static [&'static str] = &[#(#order),*];
        }
    });
    if group {
        return Ok(quote::quote!(const _: () = {
            #owner
            impl #name {
                #[doc(hidden)]
                #vis const NAMES: &'static [&'static str] = &[#layouts];
            }
        };));
    }
    if !nested {
        use crate::sig::group;
        let (params, bindings) = group(args);
        owner.extend(quote::quote! {
            impl #dialect::sql::Insert for #name {
                type Values<'a> = #params;
                fn values(&self) -> Self::Values<'_> { #bindings }
            }
        });
    }
    for (i, (sql, ty, id)) in stored.values().enumerate() {
        listed.push((count + i, id, ty, sql.clone(), quote::quote!(None)));
    }
    for (i, id, ty, sql, start) in listed {
        use crate::database::sql::slot;
        let slot = slot("", i);
        members.extend(quote::quote!(#vis #id: T,));
        slots.extend(quote::quote!(#id: (#i, #sql, ::core::option::Option::#start, #slot),));
        owner.extend(quote::quote!(impl #dialect::sql::Field<#i> for #name { type Value = #ty; }));
    }
    let fields = if stored.is_empty() {
        quote::quote!(Self)
    } else {
        let all = names.fresh("Columns");
        owner.extend(quote::quote!(#vis struct #all { #shape }));
        quote::quote!(#all)
    };
    let relation = format!("\"{}\"", escaped(&table).replace('.', "\".\""));
    if !members.is_empty() {
        let record = names.fresh("Fields");
        owner.extend(quote::quote! {
            #vis struct #record<T> { #members }
            impl #name {
                #[doc(hidden)]
                #vis const FIELDS: #record<(usize, &'static str, ::core::option::Option<::core::num::NonZeroUsize>, &'static str)> =
                    #record { #slots };
            }
        });
    }
    let extras = stored.keys();
    let values = (!nested).then_some(values);
    let values = values.iter().filter_map(Sql::literal);
    Ok(quote::quote! {
        const _: () = {
            #owner
            impl #dialect::sql::Table for #name {
                type Columns = #fields;
                const TABLE: &'static str = #table;
            }
            impl #name {
                #(#[doc(hidden)]
                #vis const VALUES: &'static str = #values;)*
                #[doc(hidden)]
                #vis const RELATION: &'static str = #relation;
                #[doc(hidden)]
                #vis const COLUMNS: #dialect::sql::Names<'static, #count> = match #dialect::sql::Names::new(
                    [#layouts], &[#(#extras),*]
                ) {
                    ::core::result::Result::Ok(columns) => columns,
                    ::core::result::Result::Err(#dialect::sql::Invalid::Width(_)) => panic!("invalid column count"),
                    ::core::result::Result::Err(#dialect::sql::Invalid::Repeat { .. }) => panic!("duplicate column"),
                    ::core::result::Result::Err(#dialect::sql::Invalid::Overflow(_)) => panic!("column length overflow"),
                };
            }
            let _ = #name::COLUMNS;
        };
    })
}

fn rename(name: &mut Option<String>, literal: syn::LitStr) -> syn::Result<()> {
    if name.is_some() {
        return ext::reject(literal, "duplicate database attribute");
    }
    let value = literal.value();
    if value.contains('\0') {
        return ext::reject(literal, "database identifier contains NUL");
    }
    *name = Some(value);
    Ok(())
}

pub(super) fn snake(name: &str) -> String {
    let mut result = String::new();
    for (index, letter) in name.chars().enumerate() {
        if index != 0 && letter.is_uppercase() {
            result.push('_');
        }
        result.extend(letter.to_lowercase());
    }
    result
}

fn escaped(name: &str) -> String {
    name.replace('"', "\"\"")
}
