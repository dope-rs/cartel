use crate::{database::Dialect, ext};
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
    Rows,
    Stream(bool),
    Cursor,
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
            "rows" => Self::Rows,
            "cursor" => Self::Cursor,
            "stream" => Self::Stream(false),
            "stream_owned" => Self::Stream(true),
            "scalar" => Self::Scalar,
            "value" => Self::Value,
            "optional_value" => Self::OptionalValue,
            "command" => Self::Command,
            "required" => Self::Required,
            _ => return None,
        })
    }
    pub(crate) fn parse(input: parse::ParseStream<'_>) -> syn::Result<(Self, Span)> {
        let mode: syn::Ident = input.parse()?;
        Self::named(&mode.to_string())
            .map(|kind| (kind, mode.span()))
            .ok_or_else(|| syn::Error::new_spanned(mode, "unknown query mode"))
    }
}

pub(super) struct Query {
    pub(super) params: Parameters,
    pub(super) sql: TokenStream,
    pub(super) read_only: bool,
    pub(super) row: TokenStream,
    pub(super) mode: (Mode, Span),
}

pub(super) struct Parameters {
    pub(super) inputs: Vec<(syn::Ident, syn::Type)>,
    pub(super) args: syn::Ident,
    pub(super) names: Names<Option<(usize, Option<usize>)>>,
    pub(super) captures: Vec<usize>,
    uses: TokenStream,
}

impl Parameters {
    pub(super) fn parse(sig: &mut syn::Signature, attrs: &[syn::Attribute]) -> syn::Result<Self> {
        Query::validate(sig, attrs)?;
        if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
            return Err(syn::Error::new_spanned(
                &sig.generics,
                "query parameters are concrete",
            ));
        }
        let mut names = Names::<Option<_>>::default();
        let args = mem::take(&mut sig.inputs);
        names.visit_signature(sig);
        let mut inputs = Vec::with_capacity(args.len());
        for arg in args {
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
            let id = match *param.pat {
                syn::Pat::Ident(name) if ext::is_plain(&name) => name.ident,
                pat => {
                    return Err(syn::Error::new(
                        pat.span(),
                        "query params must be plain identifiers",
                    ));
                }
            };
            names.visit_type(&param.ty);
            let slot = names.saved.entry(ext::name(&id)).or_default();
            slot.get_or_insert((inputs.len(), None));
            inputs.push((id, *param.ty));
        }
        let args = names.fresh("__cartel_arguments_");
        Ok(Self {
            args,
            inputs,
            names,
            captures: Vec::new(),
            uses: TokenStream::new(),
        })
    }

    pub(super) fn is_parameter(&self, name: &str) -> bool {
        !self.inputs.is_empty() && matches!(self.names.saved.get(name), Some(Some(_)))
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
        let id = ext::expr_ident(expr)
            .ok_or_else(|| syn::Error::new_spanned(expr, "capture names a query parameter"))?;
        let Some(Some((index, first))) = self.names.saved.get_mut(&ext::name(id)) else {
            return Err(syn::Error::new_spanned(id, "unknown query parameter"));
        };
        let ty = ext::referent(&self.inputs[*index].1);
        self.uses.extend(quote!(&#id,));
        if UNIQUE {
            if let Some(slot) = *first {
                return Ok((ty, slot + 1));
            }
            *first = Some(self.captures.len());
        }
        self.captures.push(*index);
        Ok((ty, self.captures.len()))
    }

    pub(super) fn types(&self) -> impl DoubleEndedIterator<Item = &syn::Type> + Clone {
        self.captures
            .iter()
            .map(|&index| ext::referent(&self.inputs[index].1))
    }

    pub(super) fn references(&self, proofs: &mut TokenStream) {
        let uses = &self.uses;
        if !uses.is_empty() {
            let decls = self.inputs.iter().map(|(id, ty)| quote!(#id: #ty));
            let names = self.inputs.iter().map(|input| &input.0);
            proofs.extend(quote!(let _ = |#(#decls),*| {let _ = (#(&#names,)* #uses);};));
        }
    }

    pub(super) fn bindings(&self) -> TokenStream {
        let args = &self.args;
        ext::list(self.captures.iter().map(|&index| {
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
        mode: (Mode, Span),
        dialect: Dialect,
        root: &TokenStream,
        owner: &syn::Ident,
    ) -> syn::Result<Self> {
        let sig = &mut fun.sig;
        let mut params = Parameters::parse(sig, &fun.attrs)?;
        let output = match (
            mode.0,
            mem::replace(&mut sig.output, syn::ReturnType::Default),
        ) {
            (Mode::Command | Mode::Required, syn::ReturnType::Default) => syn::parse_quote!(()),
            (Mode::Command, syn::ReturnType::Type(_, ty)) if matches!(dialect, Dialect::Sqlite) => {
                *ty
            }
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
        let row = Self::row(output, mode, dialect, root, owner);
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
            read_only: false,
            row,
            mode,
        })
    }

    pub(crate) fn row(
        mut output: syn::Type,
        (mode, span): (Mode, Span),
        dialect: Dialect,
        root: &TokenStream,
        owner: &syn::Ident,
    ) -> TokenStream {
        visit_mut::VisitMut::visit_type_mut(&mut Resolve(owner), &mut output);
        let (name, span) = match mode {
            Mode::One | Mode::Value => return quote!(#output),
            Mode::Command if matches!(dialect, Dialect::Sqlite) => return quote!(#output),
            Mode::First | Mode::OptionalValue => ("First", span),
            Mode::All => ("Many", span),
            Mode::Rows => ("Stream", span),
            Mode::Stream(_) | Mode::Cursor => ("Stream", Span::call_site()),
            Mode::Scalar => ("Scalar", span),
            Mode::Command | Mode::Required => ("Command", span),
        };
        let kind = syn::Ident::new(name, span);
        quote!(<#output as #root::sql::Output<#root::sql::#kind> >::Row)
    }

    pub(crate) fn validate(sig: &syn::Signature, attrs: &[syn::Attribute]) -> syn::Result<()> {
        if let syn::Safety::Unsafe(mark) = &sig.safety {
            return Err(syn::Error::new_spanned(mark, "query must not be unsafe"));
        }
        for (present, message) in [
            (sig.asyncness.is_some(), "query must not be async"),
            (sig.constness.is_some(), "query must not be const"),
            (sig.abi.is_some(), "query must not be extern"),
            (sig.variadic.is_some(), "query must not be variadic"),
        ] {
            if present {
                return Err(syn::Error::new(sig.span(), message));
            }
        }
        for attr in attrs {
            if !attr.path().get_ident().is_some_and(|id| {
                matches!(
                    id.to_string().as_str(),
                    "doc" | "inline" | "cold" | "must_use" | "deprecated" | "track_caller"
                )
            }) {
                return Err(syn::Error::new_spanned(
                    attr,
                    "query functions support only doc, inline, cold, must_use, deprecated, and track_caller attributes",
                ));
            }
        }
        Ok(())
    }
}
