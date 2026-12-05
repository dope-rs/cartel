use proc_macro2::{Span, TokenStream};
use quote::quote;
use std::mem;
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
    pub(crate) fn named(name: &str) -> Option<Self> {
        Some(match name {
            "one" => Self::One,
            "first" => Self::First,
            "all" => Self::All,
            "stream" => Self::Stream,
            "scalar" => Self::Scalar,
            "value" => Self::Value,
            "optional_value" => Self::OptionalValue,
            "command" => Self::Command,
            "required" => Self::Required,
            _ => return None,
        })
    }
}

impl parse::Parse for Mode {
    fn parse(input: parse::ParseStream<'_>) -> syn::Result<Self> {
        let mode: syn::Ident = input.parse()?;
        Self::named(&mode.to_string())
            .ok_or_else(|| syn::Error::new_spanned(mode, "unknown query mode"))
    }
}

pub(super) struct Query {
    pub(super) params: Parameters,
    pub(super) sql: syn::LitStr,
    pub(super) row: syn::Type,
    pub(super) mode: Mode,
    pub(super) names: Names,
}

pub(super) struct Parameters {
    pub(super) inputs: Vec<(syn::Ident, syn::Type)>,
    pub(super) args: syn::Ident,
    pub(super) captures: Vec<(syn::Type, TokenStream)>,
}

impl Parameters {
    pub(super) fn parse(
        sig: &mut syn::Signature,
        attrs: &[syn::Attribute],
    ) -> syn::Result<(Self, Names)> {
        Query::validate(sig, attrs)?;
        if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
            return Err(syn::Error::new_spanned(
                &sig.generics,
                "query parameters are concrete",
            ));
        }
        let mut names = Names::default();
        names.visit_signature(sig);
        let inputs = mem::take(&mut sig.inputs)
            .into_iter()
            .map(Query::fn_arg)
            .collect::<syn::Result<_>>()?;
        Ok((
            Self {
                inputs,
                args: names.fresh("__cartel_arguments_"),
                captures: Vec::new(),
            },
            names,
        ))
    }

    pub(super) fn capture(&mut self, expr: &syn::Expr) -> syn::Result<&syn::Type> {
        let syn::Expr::Path(path) = expr else {
            return Err(syn::Error::new_spanned(
                expr,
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
        let name = crate::ext::name(id);
        let (index, (_, ty)) = self
            .inputs
            .iter()
            .enumerate()
            .find(|(_, (param, _))| crate::ext::name(param) == name)
            .ok_or_else(|| syn::Error::new_spanned(id, "unknown query parameter"))?;
        let args = &self.args;
        let single = self.inputs.len() == 1;
        let slot = syn::Index::from(index);
        let (ty, value) = match (single, ty) {
            (true, syn::Type::Reference(r)) => (r.elem.as_ref(), quote!(&**#args)),
            (false, syn::Type::Reference(r)) => (r.elem.as_ref(), quote!(&*#args.#slot)),
            (true, ty) => (ty, quote!(#args)),
            (false, ty) => (ty, quote!(&#args.#slot)),
        };
        self.captures.push((ty.clone(), value));
        Ok(ty)
    }

    pub(super) fn bindings(&self) -> TokenStream {
        self.captures
            .iter()
            .rev()
            .fold(quote!(()), |tail, (_, value)| quote!((#value, #tail)))
    }
}

struct Resolve<'a>(&'a syn::Ident);

impl visit_mut::VisitMut for Resolve<'_> {
    fn visit_type_mut(&mut self, ty: &mut syn::Type) {
        if matches!(ty, syn::Type::Path(path) if path.path.is_ident("Self")) {
            let owner = self.0;
            *ty = syn::parse_quote!(#owner);
        } else {
            visit_mut::visit_type_mut(self, ty);
        }
    }
}

impl Query {
    pub(super) fn parse(
        mut sig: syn::Signature,
        attrs: &[syn::Attribute],
        block: syn::Block,
        mode: Mode,
        root: &syn::Path,
        owner: &syn::Ident,
    ) -> syn::Result<Self> {
        let (mut params, names) = Parameters::parse(&mut sig, attrs)?;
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
        for expr in &captures.elems {
            params.capture(expr)?;
        }
        Ok(Self {
            params,
            sql: sql.clone(),
            row,
            mode,
            names,
        })
    }

    pub(crate) fn row(
        mut output: syn::Type,
        mode: Mode,
        root: &syn::Path,
        owner: &syn::Ident,
    ) -> syn::Type {
        visit_mut::VisitMut::visit_type_mut(&mut Resolve(owner), &mut output);
        let name = match mode {
            Mode::One | Mode::Value => return output,
            Mode::First | Mode::OptionalValue => "First",
            Mode::All => "Many",
            Mode::Stream => "Stream",
            Mode::Scalar => "Scalar",
            Mode::Command | Mode::Required => "Command",
        };
        let kind = syn::Ident::new(name, Span::call_site());
        syn::parse_quote!(<#output as #root::sql::Output<#root::sql::#kind>>::Row)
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
