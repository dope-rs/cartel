use crate::backend::Parameters;
use crate::database::{
    Dialect,
    model::{self, Scope},
    one,
};
use proc_macro2::TokenStream;
use quote::{ToTokens, quote, quote_spanned};
use std::iter;
use syn::spanned::Spanned as _;

pub(super) struct Bindings {
    pub(super) params: Parameters,
    pub(super) checks: TokenStream,
    pub(super) dialect: Dialect,
}

pub(super) struct Fields<'a> {
    model: (String, &'a Scope<'a>),
    joined: Option<(String, &'a Scope<'a>)>,
}

impl<'a> Fields<'a> {
    fn scope(&self, expr: &syn::Expr) -> syn::Result<&'a Scope<'a>> {
        match expr {
            syn::Expr::Path(path) if path.qself.is_none() && path.attrs.is_empty() => {
                let Some(name) = path.path.get_ident() else {
                    return Err(syn::Error::new_spanned(expr, "expected a model argument"));
                };
                let key = crate::ext::name(name);
                iter::once(&self.model)
                    .chain(&self.joined)
                    .find_map(|(arg, scope)| (*arg == key).then_some(*scope))
                    .ok_or_else(|| syn::Error::new_spanned(name, "unknown model argument"))
            }
            syn::Expr::Field(field) if field.attrs.is_empty() => {
                let scope = self.scope(&field.base)?;
                if let (syn::Member::Unnamed(index), Scope::Pair(pair)) = (&field.member, scope)
                    && let Some(part) = pair.get(index.index as usize)
                {
                    Ok(part)
                } else {
                    Err(syn::Error::new_spanned(
                        field,
                        "expected a joined model component",
                    ))
                }
            }
            _ => Err(syn::Error::new_spanned(expr, "expected a model argument")),
        }
    }

    fn field(&self, expr: &syn::Expr) -> syn::Result<(usize, &'a str, &'a syn::Type)> {
        let syn::Expr::Field(field) = expr else {
            return Err(syn::Error::new_spanned(expr, "expected a model field"));
        };
        if !field.attrs.is_empty() {
            return Err(syn::Error::new_spanned(
                field,
                "expected a plain model field",
            ));
        }
        self.scope(&field.base)?.column(field)
    }

    pub(super) fn column(&self, expr: &syn::Expr) -> syn::Result<(String, &'a syn::Type)> {
        let (alias, name, ty) = self.field(expr)?;
        Ok((format!("q{alias}.{}", model::ident(name)), ty))
    }

    pub(super) fn project(
        &self,
        expr: &syn::Expr,
        columns: &mut Vec<String>,
    ) -> syn::Result<TokenStream> {
        match expr {
            syn::Expr::Tuple(tuple) if tuple.attrs.is_empty() => {
                let mut items = tuple.elems.iter();
                let (Some(left), Some(right), None) = (items.next(), items.next(), items.next())
                else {
                    return Err(syn::Error::new_spanned(
                        tuple,
                        "project a pair of fields or models",
                    ));
                };
                let left = self.project(left, columns)?;
                let right = self.project(right, columns)?;
                Ok(quote!((#left, #right)))
            }
            syn::Expr::Field(field) if matches!(field.member, syn::Member::Named(_)) => {
                let (column, ty) = self.column(expr)?;
                columns.push(column);
                Ok(quote!(#ty))
            }
            syn::Expr::Path(_) | syn::Expr::Field(_) => Ok(self.scope(expr)?.columns(columns)),
            _ => Err(syn::Error::new_spanned(
                expr,
                "projection is a model, field, or pair",
            )),
        }
    }
}

pub(super) fn same(
    expected: &impl ToTokens,
    actual: &impl ToTokens,
    at: &syn::Expr,
) -> TokenStream {
    quote_spanned!(at.span()=>
        let _: ::core::marker::PhantomData<#expected> = ::core::marker::PhantomData::<#actual>;
    )
}

impl Bindings {
    fn argument(&self, input: &syn::Pat, first: Option<&str>) -> syn::Result<String> {
        let key = match input {
            syn::Pat::Ident(name) if crate::ext::is_plain(name) => crate::ext::name(&name.ident),
            _ => {
                return Err(syn::Error::new_spanned(
                    input,
                    "model argument is an identifier",
                ));
            }
        };
        if first == Some(key.as_str())
            || self
                .params
                .inputs
                .iter()
                .any(|(id, _)| crate::ext::name(id) == key)
        {
            return Err(syn::Error::new_spanned(
                input,
                "query argument shadows a parameter",
            ));
        }
        Ok(key)
    }

    pub(super) fn closure<'b, 's>(
        &self,
        expr: &'b syn::Expr,
        model: &'s Scope<'s>,
        joined: Option<&'s Scope<'s>>,
    ) -> syn::Result<(Fields<'s>, &'b syn::Expr)> {
        let syn::Expr::Closure(closure) = expr else {
            return Err(syn::Error::new_spanned(
                expr,
                "expected a Rust declaration closure",
            ));
        };
        let mut args = closure.inputs.iter();
        let first = match args.next() {
            Some(first)
                if closure.attrs.is_empty()
                    && closure.lifetimes.is_none()
                    && closure.asyncness.is_none()
                    && matches!(closure.output, syn::ReturnType::Default)
                    && closure.capture.is_none()
                    && closure.constness.is_none()
                    && closure.inputs.len() == 1 + usize::from(joined.is_some()) =>
            {
                self.argument(first, None)?
            }
            _ => {
                return Err(syn::Error::new_spanned(
                    closure,
                    "query closure has only its model arguments",
                ));
            }
        };
        let joined = match args.next().zip(joined) {
            Some((arg, scope)) => Some((self.argument(arg, Some(&first))?, scope)),
            None => None,
        };
        let mut body = closure.body.as_ref();
        loop {
            body = match body {
                syn::Expr::Paren(expr) if expr.attrs.is_empty() => &expr.expr,
                syn::Expr::Group(expr) if expr.attrs.is_empty() => &expr.expr,
                syn::Expr::Block(expr) if expr.attrs.is_empty() && expr.label.is_none() => {
                    let [syn::Stmt::Expr(tail, None)] = expr.block.stmts.as_slice() else {
                        return Err(syn::Error::new_spanned(
                            expr,
                            "query closure is one expression",
                        ));
                    };
                    tail
                }
                _ => break,
            };
        }
        Ok((
            Fields {
                model: (first, model),
                joined,
            },
            body,
        ))
    }

    fn placeholder(&self) -> String {
        let prefix = match self.dialect {
            Dialect::Sqlite => '?',
            Dialect::Postgres => '$',
        };
        format!("{prefix}{}", self.params.captures.len())
    }

    pub(super) fn count(&mut self, expr: &syn::Expr) -> syn::Result<String> {
        if let syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Int(value),
            attrs,
        }) = expr
            && attrs.is_empty()
        {
            if !matches!(value.suffix(), "" | "i64") {
                return Err(syn::Error::new_spanned(value, "query bound must be i64"));
            }
            return Ok(value.base10_parse::<i64>()?.to_string());
        }
        let ty = self.params.capture(expr)?;
        self.checks
            .extend(same(&quote!(::core::primitive::i64), ty, expr));
        Ok(self.placeholder())
    }

    fn parameter(&mut self, column: &syn::Type, expr: &syn::Expr) -> syn::Result<String> {
        let ty = self.params.capture(expr)?;
        self.checks.extend(quote_spanned!(expr.span()=>
            let _ = <#column as ::core::borrow::Borrow<#ty>>::borrow;
        ));
        Ok(self.placeholder())
    }

    pub(super) fn predicate(
        &mut self,
        expr: &syn::Expr,
        fields: &Fields<'_>,
    ) -> syn::Result<String> {
        let syn::Expr::MethodCall(call) = expr else {
            return Err(syn::Error::new_spanned(
                expr,
                "expected a typed field predicate",
            ));
        };
        if !call.attrs.is_empty() || call.turbofish.is_some() {
            return Err(syn::Error::new_spanned(
                call,
                "predicate takes no explicit type arguments",
            ));
        }
        let name = call.method.to_string();
        if matches!(name.as_str(), "and" | "or") {
            let left = self.predicate(&call.receiver, fields)?;
            let right = self.predicate(one(&call.args, call)?, fields)?;
            let operator = if name == "and" { "AND" } else { "OR" };
            return Ok(format!("({left} {operator} {right})"));
        }
        if name == "not" && call.args.is_empty() {
            let sql = self.predicate(&call.receiver, fields)?;
            return Ok(format!("NOT ({sql})"));
        }
        let (column, ty) = fields.column(&call.receiver)?;
        if matches!(name.as_str(), "is_null" | "is_not_null") && call.args.is_empty() {
            self.checks
                .extend(same(&quote!(::core::option::Option<_>), ty, expr));
            let negate = if name == "is_not_null" { "NOT " } else { "" };
            return Ok(format!("{column} IS {negate}NULL"));
        }
        let operator = match name.as_str() {
            "eq" => "=",
            "ne" => "<>",
            "gt" => ">",
            "ge" => ">=",
            "lt" => "<",
            "le" => "<=",
            _ => {
                return Err(syn::Error::new_spanned(
                    &call.method,
                    "unknown typed field operation",
                ));
            }
        };
        let operand = one(&call.args, call)?;
        let right = if matches!(operand, syn::Expr::Field(_)) {
            let (right, other) = fields.column(operand)?;
            self.checks.extend(same(ty, other, operand));
            right
        } else {
            self.parameter(ty, operand)?
        };
        Ok(format!("{column} {operator} {right}"))
    }

    pub(super) fn writes(
        &mut self,
        expr: &syn::Expr,
        fields: &Fields<'_>,
        columns: &mut Vec<(String, String)>,
    ) -> syn::Result<()> {
        if let syn::Expr::Tuple(tuple) = expr {
            if !tuple.attrs.is_empty() || !(2..=5).contains(&tuple.elems.len()) {
                return Err(syn::Error::new_spanned(
                    tuple,
                    "assignments contain two through five items",
                ));
            }
            for item in &tuple.elems {
                self.writes(item, fields, columns)?;
            }
            return Ok(());
        }
        let syn::Expr::MethodCall(call) = expr else {
            return Err(syn::Error::new_spanned(
                expr,
                "expected field.set(parameter)",
            ));
        };
        if !call.attrs.is_empty() || call.method != "set" || call.turbofish.is_some() {
            return Err(syn::Error::new_spanned(
                call,
                "expected field.set(parameter)",
            ));
        }
        let (_, name, ty) = fields.field(&call.receiver)?;
        let value = self.parameter(ty, one(&call.args, call)?)?;
        columns.push((model::ident(name), value));
        Ok(())
    }
}
