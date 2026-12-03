use proc_macro2::{Span, TokenStream};
use syn::spanned::Spanned as _;
use syn::visit::Visit as _;
use syn::{parse, punctuated, visit_mut};

mod names;
pub(super) use names::Names;

#[derive(Clone, Copy)]
pub(super) enum Mode {
    One,
    First,
    All,
    Stream,
    Scalar,
    Value,
    OptionalValue,
    Command,
    Required,
}

impl Mode {
    pub(crate) fn tokens(self, root: &syn::Path) -> TokenStream {
        let name = match self {
            Self::One => "One",
            Self::First => "First",
            Self::All => "Many",
            Self::Stream => "Stream",
            Self::Scalar => "Scalar",
            Self::Value => "Value",
            Self::OptionalValue => "OptionalValue",
            Self::Command => "Command",
            Self::Required => "Required",
        };
        let name = syn::Ident::new(name, Span::call_site());
        quote::quote!(#root::sql::#name)
    }
}

impl parse::Parse for Mode {
    fn parse(input: parse::ParseStream<'_>) -> syn::Result<Self> {
        let mode: syn::Ident = input.parse()?;
        match mode.to_string().as_str() {
            "one" => Ok(Self::One),
            "first" => Ok(Self::First),
            "all" => Ok(Self::All),
            "stream" => Ok(Self::Stream),
            "scalar" => Ok(Self::Scalar),
            "value" => Ok(Self::Value),
            "optional_value" => Ok(Self::OptionalValue),
            "command" => Ok(Self::Command),
            "required" => Ok(Self::Required),
            _ => Err(syn::Error::new_spanned(mode, "unknown query mode")),
        }
    }
}

pub(super) struct Query {
    pub(super) params: Vec<(syn::Ident, syn::Type)>,
    pub(super) captures: Vec<syn::Expr>,
    pub(super) sql: syn::LitStr,
    pub(super) row: syn::Type,
    pub(super) mode: Mode,
    pub(super) names: Names,
    pub(super) binding: Option<proc_macro2::TokenStream>,
    pub(super) models: Vec<syn::Ident>,
}

struct Resolve<'a>(&'a syn::Type);

impl visit_mut::VisitMut for Resolve<'_> {
    fn visit_type_mut(&mut self, ty: &mut syn::Type) {
        if matches!(ty, syn::Type::Path(path) if path.path.is_ident("Self")) {
            *ty = self.0.clone();
        } else {
            visit_mut::visit_type_mut(self, ty);
        }
    }
}

impl Query {
    pub(super) fn parse(
        sig: syn::Signature,
        attrs: &[syn::Attribute],
        block: syn::Block,
        mode: Mode,
        root: &syn::Path,
        owner: &syn::Type,
    ) -> syn::Result<Self> {
        Self::validate(&sig, attrs)?;
        if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
            return Err(syn::Error::new(
                sig.generics.span(),
                "query methods do not support generics",
            ));
        }
        let mut names = Names::default();
        names.visit_signature(&sig);
        names.visit_block(&block);
        let params = sig
            .inputs
            .into_iter()
            .map(Self::fn_arg)
            .collect::<syn::Result<_>>()?;
        let output = match (mode, sig.output) {
            (Mode::Command | Mode::Required, syn::ReturnType::Default) => syn::parse_quote!(()),
            (Mode::Command | Mode::Required, output) => {
                return Err(syn::Error::new_spanned(
                    output,
                    "command queries have no row type",
                ));
            }
            (_, syn::ReturnType::Type(_, ty)) => *ty,
            (_, syn::ReturnType::Default) => {
                return Err(syn::Error::new_spanned(
                    sig.ident,
                    "query requires its row type",
                ));
            }
        };
        let row = Self::row(output, mode, root, owner);
        let [syn::Stmt::Expr(syn::Expr::Tuple(body), None)] = block.stmts.as_slice() else {
            return Err(syn::Error::new_spanned(
                block,
                "expected (SQL literal, (ordered captures))",
            ));
        };
        let mut body = body.elems.iter();
        let (Some(syn::Expr::Lit(sql)), Some(syn::Expr::Tuple(captures)), None) =
            (body.next(), body.next(), body.next())
        else {
            return Err(syn::Error::new_spanned(
                block,
                "expected (SQL literal, (ordered captures))",
            ));
        };
        let syn::Lit::Str(sql) = &sql.lit else {
            return Err(syn::Error::new_spanned(sql, "SQL must be a string literal"));
        };
        Ok(Self {
            params,
            captures: captures.elems.iter().cloned().collect(),
            sql: sql.clone(),
            row,
            mode,
            names,
            binding: None,
            models: Vec::new(),
        })
    }

    pub(crate) fn row(
        mut output: syn::Type,
        mode: Mode,
        root: &syn::Path,
        owner: &syn::Type,
    ) -> syn::Type {
        visit_mut::VisitMut::visit_type_mut(&mut Resolve(owner), &mut output);
        let mode = mode.tokens(root);
        syn::parse_quote!(<#output as #root::sql::Output<#mode>>::Row)
    }

    pub(crate) fn bindings(
        &self,
        args: &syn::Ident,
    ) -> syn::Result<(Vec<syn::Type>, proc_macro2::TokenStream)> {
        let single = self.params.len() == 1;
        let borrow = |index: usize, ty: &syn::Type| {
            let index = syn::Index::from(index);
            match (single, ty) {
                (true, syn::Type::Reference(_)) => quote::quote!(&**#args),
                (true, _) => quote::quote!(#args),
                (false, syn::Type::Reference(_)) => quote::quote!(&*#args.#index),
                (false, _) => quote::quote!(&#args.#index),
            }
        };
        let mut types = Vec::new();
        let mut values = Vec::new();
        for capture in &self.captures {
            let syn::Expr::Path(path) = capture else {
                return Err(syn::Error::new_spanned(
                    capture,
                    "capture names a query parameter",
                ));
            };
            let Some(id) = path
                .path
                .get_ident()
                .filter(|_| path.qself.is_none() && path.attrs.is_empty())
            else {
                return Err(syn::Error::new_spanned(
                    path,
                    "capture names a query parameter",
                ));
            };
            let Some((index, (_, ty))) = self
                .params
                .iter()
                .enumerate()
                .find(|(_, (param, _))| crate::ext::name(param) == crate::ext::name(id))
            else {
                return Err(syn::Error::new_spanned(id, "unknown query parameter"));
            };
            types.push(match ty {
                syn::Type::Reference(borrow) => *borrow.elem.clone(),
                ty => ty.clone(),
            });
            values.push(borrow(index, ty));
        }
        let body = if let Some(binding) = &self.binding {
            let locals = self.params.iter().enumerate().map(|(index, (id, ty))| {
                let value = borrow(index, ty);
                quote::quote!(let #id = #value;)
            });
            quote::quote!(#(#locals)* #binding)
        } else {
            values.into_iter().rev().fold(
                quote::quote!(()),
                |tail, head| quote::quote!((#head, #tail)),
            )
        };
        Ok((types, body))
    }

    pub(crate) fn validate(sig: &syn::Signature, attrs: &[syn::Attribute]) -> syn::Result<()> {
        if let syn::Safety::Unsafe(mark) = &sig.safety {
            return Err(syn::Error::new_spanned(mark, "query must not be unsafe"));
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
                format!("query must not be {kind}"),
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

    pub(crate) fn fn_arg(arg: syn::FnArg) -> syn::Result<(syn::Ident, syn::Type)> {
        let syn::FnArg::Typed(param) = arg else {
            return Err(syn::Error::new(
                arg.span(),
                "query methods do not support self",
            ));
        };
        if let Some(attr) = param.attrs.first() {
            return Err(syn::Error::new_spanned(
                attr,
                "query parameter attributes are not supported",
            ));
        }
        let syn::Pat::Ident(ident) = *param.pat else {
            return Err(syn::Error::new(
                param.pat.span(),
                "query params must be plain identifiers",
            ));
        };
        if !ident.attrs.is_empty()
            || ident.by_ref.is_some()
            || ident.mutability.is_some()
            || ident.subpat.is_some()
        {
            return Err(syn::Error::new(
                ident.span(),
                "query params must be plain identifiers",
            ));
        }
        Ok((ident.ident, *param.ty))
    }
}

pub(super) fn fields(
    input: &syn::ItemStruct,
) -> syn::Result<&punctuated::Punctuated<syn::Field, syn::Token![,]>> {
    if let syn::Fields::Named(fields) = &input.fields {
        Ok(&fields.named)
    } else {
        Err(syn::Error::new_spanned(input, "row requires named fields"))
    }
}
