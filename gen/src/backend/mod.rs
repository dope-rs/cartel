use crate::emit::token::{COMMA, PAREN_CLOSE, SPACE, fragment};
use crate::emit;
use crate::ext::SqlIdent as _;
use crate::plan;
use crate::shape;
use std::collections;

use syn::spanned::Spanned as _;

mod names;
pub(super) use names::Names;
mod tables;
pub(super) use tables::TableBackend;

pub(super) fn scope() -> syn::Ident {
    syn::Ident::new("scope", proc_macro2::Span::mixed_site())
}

pub(super) trait Backend {
    fn dialect() -> Dialect;
}

pub(super) type Param = (syn::Ident, syn::Type);
pub(super) type Capture = (usize, proc_macro2::Span);

pub(super) struct Compiled<'a> {
    pub(super) params: Vec<Param>,
    pub(super) captures: Vec<Capture>,
    pub(super) nonnegative: Vec<(usize, plan::Bound)>,
    pub(super) plan: emit::Plan<'a>,
    pub(super) proof: proc_macro2::TokenStream,
    pub(super) names: Names,
}

impl<'a> Compiled<'a> {
    pub(super) fn validate(
        sig: &syn::Signature,
        attrs: &[syn::Attribute],
        owner: &str,
    ) -> syn::Result<()> {
        if let syn::Safety::Unsafe(mark) = &sig.safety {
            return Err(syn::Error::new_spanned(
                mark,
                format!("{owner} must not be unsafe"),
            ));
        }
        let kind = if sig.asyncness.is_some() {
            Some("async")
        } else if sig.constness.is_some() {
            Some("const")
        } else if sig.abi.is_some() {
            Some("extern")
        } else if sig.variadic.is_some() {
            Some("variadic")
        } else {
            None
        };
        if let Some(kind) = kind {
            return Err(syn::Error::new(
                sig.span(),
                format!("{owner} must not be {kind}"),
            ));
        }
        for attr in attrs {
            let path = attr.path();
            if !path.is_ident("doc")
                && !path.is_ident("inline")
                && !path.is_ident("cold")
                && !path.is_ident("must_use")
                && !path.is_ident("deprecated")
                && !path.is_ident("track_caller")
            {
                return Err(syn::Error::new_spanned(
                    attr,
                    "query functions support only doc, inline, cold, must_use, deprecated, and track_caller attributes",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn build<B: Backend>(
        generics: &syn::Generics,
        inputs: impl ExactSizeIterator<Item = syn::Result<Param>>,
        block: syn::Block,
        output: &'a syn::ReturnType,
    ) -> syn::Result<Self> {
        if !generics.params.is_empty() || generics.where_clause.is_some() {
            return Err(syn::Error::new(
                generics.span(),
                "query methods do not support generics",
            ));
        }

        let mut params = Vec::with_capacity(inputs.len());
        for input in inputs {
            params.push(input?);
        }

        let (block, mut names) = names::lower(block, &params)?;
        syn::visit::Visit::visit_return_type(&mut names, output);
        for (_, ty) in &params {
            syn::visit::Visit::visit_type(&mut names, ty);
        }
        let (ctes, body) = shape::CteBinding::extract_from(&block)?;

        let dialect = B::dialect();
        let mut state = plan::State {
            names: &mut names,
            checks: proc_macro2::TokenStream::new(),
            params: &params,
            captures: Vec::new(),
            nonnegative: Vec::new(),
            return_type: output,
            dialect: &dialect,
            cte_map: collections::BTreeMap::new(),
        };
        let mut prefix: Vec<proc_macro2::TokenStream> = Vec::new();
        if !ctes.is_empty() {
            prefix.push(fragment("WITH "));
            for (i, cte) in ctes.iter().enumerate() {
                if i > 0 {
                    prefix.push(fragment(COMMA));
                }
                let name = crate::ext::name(cte.name);
                let name_str = name.quoted();
                prefix.push(quote::quote! { #name_str });
                prefix.push(fragment(" AS ("));
                let path = plan::cte::build(&mut state, cte.inner_chain, &mut prefix)?;
                if state.cte_map.insert(name, path).is_some() {
                    return Err(syn::Error::new(
                        cte.name.span(),
                        format!("duplicate CTE name `{}`", cte.name),
                    ));
                }
                prefix.push(fragment(PAREN_CLOSE));
            }
            prefix.push(fragment(SPACE));
        }

        let shape = shape::QueryShape::parse(body, &state.cte_map)?;
        let mut plan = plan::query::build(&mut state, &shape)?;
        if !prefix.is_empty() {
            let mut sql = emit::section(&prefix);
            sql.extend(plan.sql_parts);
            plan.sql_parts = sql;
        }
        let rt = &dialect.rt_crate;
        let scope = scope();
        let tys = params.iter().map(|(_, ty)| ty);
        let ids = params.iter().map(|(id, _)| id);
        let result = &plan.result;
        let checks = state.checks;
        let proof = quote::quote! {
            const _: fn(&#rt::dsl::Scope, #(#tys),*) #output =
                |#scope, #(#ids),*| { #checks #result };
        };
        let captures = state.captures;
        let nonneg = state.nonnegative;
        Ok(Self {
            params,
            captures,
            nonnegative: nonneg,
            plan,
            proof,
            names,
        })
    }

    pub(super) fn fn_arg(arg: syn::FnArg) -> syn::Result<Param> {
        let syn::FnArg::Typed(param) = arg else {
            return Err(syn::Error::new(
                arg.span(),
                "query methods do not support `self` parameters",
            ));
        };
        if let Some(attr) = param.attrs.first() {
            return Err(syn::Error::new(
                attr.span(),
                "query method parameter attributes are not supported",
            ));
        }
        let syn::Pat::Ident(ident) = *param.pat else {
            return Err(syn::Error::new(
                param.pat.span(),
                "query method params must be plain identifiers",
            ));
        };
        if !ident.attrs.is_empty()
            || ident.by_ref.is_some()
            || ident.mutability.is_some()
            || ident.subpat.is_some()
        {
            return Err(syn::Error::new(
                ident.span(),
                "query method params must be plain identifiers",
            ));
        }
        Ok((ident.ident, *param.ty))
    }
}

pub(super) struct TableSpec<'a> {
    pub(super) input: &'a syn::DeriveInput,
    pub(super) table_name: String,
    fields: &'a syn::punctuated::Punctuated<syn::Field, syn::Token![,]>,
}

impl TableSpec<'_> {
    pub(super) fn fields(&self) -> impl ExactSizeIterator<Item = &syn::Field> + Clone {
        self.fields.pairs().map(|pair| pair.into_value())
    }

    pub(super) fn columns(&self) -> syn::Result<proc_macro2::TokenStream> {
        let mut select = String::new();
        let mut qualified = proc_macro2::TokenStream::new();
        let count = self.fields.len();
        for (index, field) in self.fields().enumerate() {
            let Some(name) = &field.ident else {
                return Err(syn::Error::new(field.span(), "expected a named field"));
            };
            let column = crate::ext::unraw(&name.to_string()).quoted();
            let comma = if index + 1 < count { "," } else { "" };
            select.push_str(&column);
            select.push_str(comma);
            let suffix = format!(".{column}{comma}");
            qualified.extend(quote::quote! { prefix, #suffix, });
        }
        let columns = count as u16;
        let parts = 2 * count;
        Ok(quote::quote! {
            #[doc(hidden)]
            pub const __CARTEL_SELECT_COLS: &'static str = #select;
            #[doc(hidden)]
            pub const __CARTEL_N_COLS: u16 = #columns;

            #[doc(hidden)]
            pub const fn __cartel_select_cols(prefix: &str) -> [&str; #parts] {
                [#qualified]
            }
        })
    }
}

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Pg,
    Sqlite,
}

pub(super) struct Dialect {
    pub(super) rt_crate: syn::Path,
    pub(super) kind: Kind,
}

impl Dialect {
    pub(super) fn text(&self, parts: &proc_macro2::TokenStream) -> proc_macro2::TokenStream {
        let rt = &self.rt_crate;
        // SAFETY: LEN is the checked const sum of the same complete UTF-8 fragments.
        quote::quote! {{
            const PARTS: &[&[&str]] = &[#parts];
            const LEN: usize = const {
                match #rt::sql::raw::try_len(PARTS) {
                    ::core::result::Result::Ok(len) => len,
                    ::core::result::Result::Err(_) => ::core::panic!("sql length"),
                }
            };
            const TEXT: #rt::sql::Text<LEN> = unsafe {
                #rt::sql::raw::concat(PARTS)
            };
            TEXT.as_str()
        }}
    }

    pub(super) fn boolean(&self, value: bool) -> proc_macro2::TokenStream {
        fragment(match (self.kind, value) {
            (Kind::Pg, true) => "TRUE",
            (Kind::Pg, false) => "FALSE",
            (Kind::Sqlite, true) => "1",
            (Kind::Sqlite, false) => "0",
        })
    }

    pub(super) fn pg_clause(
        &self,
        text: &str,
        operation: &str,
        span: proc_macro2::Span,
    ) -> proc_macro2::TokenStream {
        match self.kind {
            Kind::Pg => fragment(text),
            Kind::Sqlite => syn::Error::new(span, format!("SQLite does not support `{operation}`"))
                .to_compile_error(),
        }
    }

    pub(super) fn placeholder(&self, idx0: usize, ty: &syn::Type) -> proc_macro2::TokenStream {
        let index = idx0 + 1;
        let s = match self.kind {
            Kind::Pg if Self::is_ltree_param(ty) => format!("${index}::ltree"),
            Kind::Pg => format!("${index}"),
            Kind::Sqlite => format!("?{index}"),
        };
        quote::quote! { #s }
    }

    fn is_ltree_param(ty: &syn::Type) -> bool {
        let syn::Type::Path(path) = ty else {
            return false;
        };
        path.qself.is_none()
            && path
                .path
                .segments
                .last()
                .is_some_and(|segment| segment.ident == "Ltree" && segment.arguments.is_empty())
    }
}
