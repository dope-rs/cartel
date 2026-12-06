use proc_macro2::{Span, TokenStream};
use quote::quote;
use std::mem;
use syn::spanned::Spanned as _;
use syn::visit::Visit as _;
use syn::{parse, visit_mut};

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
    pub(super) sql: TokenStream,
    pub(super) row: syn::Type,
    pub(super) mode: Mode,
    pub(super) names: Names,
}

pub(super) struct Parameters {
    pub(super) inputs: Vec<(syn::Ident, syn::Type)>,
    pub(super) args: syn::Ident,
    pub(super) captures: Vec<usize>,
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

    pub(super) fn capture<const UNIQUE: bool>(
        &mut self,
        mut expr: &syn::Expr,
    ) -> syn::Result<(&syn::Type, usize)> {
        while UNIQUE
            && let syn::Expr::Reference(borrow) = expr
            && borrow.attrs.is_empty()
            && borrow.mutability.is_none()
        {
            expr = &borrow.expr;
        }
        let id = crate::ext::expr_ident(expr)
            .ok_or_else(|| syn::Error::new_spanned(expr, "capture names a query parameter"))?;
        let name = crate::ext::name(id);
        let (index, (_, ty)) = self
            .inputs
            .iter()
            .enumerate()
            .find(|(_index, (param, _ty))| crate::ext::name(param) == name)
            .ok_or_else(|| syn::Error::new_spanned(id, "unknown query parameter"))?;
        let ty = crate::ext::referent(ty);
        if UNIQUE && let Some(slot) = self.captures.iter().position(|&i| i == index) {
            return Ok((ty, slot + 1));
        }
        self.captures.push(index);
        Ok((ty, self.captures.len()))
    }

    pub(super) fn ty(&self, slot: usize) -> &syn::Type {
        crate::ext::referent(&self.inputs[self.captures[slot]].1)
    }

    pub(super) fn bindings(&self) -> TokenStream {
        let args = &self.args;
        crate::ext::list(self.captures.iter().map(|&index| {
            let slot = syn::Index::from(index);
            match (self.inputs.len() == 1, &self.inputs[index].1) {
                (true, syn::Type::Reference(_)) => quote!(&**#args),
                (false, syn::Type::Reference(_)) => quote!(&*#args.#slot),
                (true, _ty) => quote!(#args),
                (false, _ty) => quote!(&#args.#slot),
            }
        }))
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
        fun: &mut syn::ImplItemFn,
        mode: Mode,
        root: &TokenStream,
        owner: &syn::Ident,
    ) -> syn::Result<Self> {
        let sig = &mut fun.sig;
        let (mut params, names) = Parameters::parse(sig, &fun.attrs)?;
        let output = match (
            mode,
            mem::replace(&mut sig.output, syn::ReturnType::Default),
        ) {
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
                    &sig.ident,
                    "query requires its row type",
                ));
            }
        };
        let row = Self::row(output, mode, root, owner);
        let (sql, captures) = if let [syn::Stmt::Expr(syn::Expr::Tuple(body), None)] =
            fun.block.stmts.as_slice()
            && body.elems.len() == 2
            && let (syn::Expr::Lit(sql), syn::Expr::Tuple(captures)) =
                (&body.elems[0], &body.elems[1])
        {
            (sql, captures)
        } else {
            return Err(syn::Error::new_spanned(
                &fun.block,
                "expected (SQL literal, (ordered captures))",
            ));
        };
        let syn::Lit::Str(sql) = &sql.lit else {
            return Err(syn::Error::new_spanned(sql, "SQL must be a string literal"));
        };
        for expr in &captures.elems {
            params.capture::<false>(expr)?;
        }
        Ok(Self {
            params,
            sql: quote!(#sql),
            row,
            mode,
            names,
        })
    }

    pub(crate) fn row(
        mut output: syn::Type,
        mode: Mode,
        root: &TokenStream,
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
        match *param.pat {
            syn::Pat::Ident(name) if crate::ext::is_plain(&name) => Ok((name.ident, *param.ty)),
            pat => Err(syn::Error::new(
                pat.span(),
                "query params must be plain identifiers",
            )),
        }
    }
}
