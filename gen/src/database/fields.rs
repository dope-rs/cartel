use crate::{
    database::{
        self,
        compiler::{self, model, scope},
        scalar,
    },
    ext,
};
use std::borrow;

pub(super) struct Fields<'a> {
    pub(super) args: Vec<database::Named<'a>>,
    pub(super) scoped: bool,
    pub(super) target: Option<&'a scope::Scope<'a>>,
    pub(super) excluded: Option<&'a scope::Scope<'a>>,
}

pub(super) const FOLDS: [&str; 5] = ["count", "sum", "avg", "min", "max"];

pub(super) fn count() -> (database::sql::Sql, proc_macro2::TokenStream) {
    ("COUNT(*)".into(), quote::quote!(i64))
}

impl<'a> Fields<'a> {
    pub(super) fn argument(&self, id: &syn::Ident) -> Option<&'a scope::Scope<'a>> {
        let name = ext::name(id);
        let (_, _, scope) = self.args.iter().find(|(key, _id, _scope)| *key == name)?;
        Some(*scope)
    }

    pub(super) fn select(
        &self,
        field: &syn::ExprField,
        write: bool,
    ) -> syn::Result<model::Select<'a>> {
        use std::ptr::eq;
        if !field.attrs.is_empty() {
            return ext::reject(field, "expected a plain model field");
        }
        let scope = match &*field.base {
            syn::Expr::Field(parent) => match self.select(parent, false)? {
                model::Select::Row(scope) => scope,
                _ => return ext::reject(parent, "expected a joined model component"),
            },
            expr if let Some(id) = ext::ident(expr) => match self.argument(id) {
                Some(scope) => borrow::Cow::Borrowed(scope),
                None => return ext::reject(id, "unknown model argument"),
            },
            expr => return ext::reject(expr, "expected a model argument"),
        };
        let row = scope.as_ref();
        if write && !matches!(self.args.first(), Some(arg) if eq(row, arg.2)) {
            return ext::reject(field, "expected a target model field");
        }
        if !write && matches!(self.target, Some(target) if eq(row, target)) {
            return ext::reject(field, "insert values read only source fields");
        }
        let excluded = matches!(self.excluded, Some(target) if eq(row, target));
        let selected = model::Select::member(scope, field, !write && self.scoped && !excluded)?;
        Ok(match selected {
            model::Select::Value(name, ty, outer) if excluded => {
                model::Select::Value(database::sql::Sql::from("EXCLUDED.") + name, ty, outer)
            }
            other => other,
        })
    }

    pub(super) fn value(&self, expr: &syn::Expr) -> Option<(database::sql::Sql, &'a syn::Type)> {
        let scope::Scope::Value(slot, ty) = self.argument(ext::ident(expr)?)? else {
            return None;
        };
        Some((database::sql::Sql::input(*slot), ty))
    }

    pub(super) fn field(
        &self,
        expr: &syn::Expr,
    ) -> syn::Result<(database::sql::Sql, borrow::Cow<'a, syn::Type>)> {
        let syn::Expr::Field(field) = expr else {
            return ext::reject(expr, "expected a model field");
        };
        match self.select(field, true)? {
            model::Select::Value(sql, ty, _) => Ok((sql, ty)),
            _ => ext::reject(field, "expected a target model field"),
        }
    }

    pub(super) fn expr(
        &self,
        expr: &syn::Expr,
        ctx: &mut compiler::Compiler,
    ) -> syn::Result<(database::sql::Sql, syn::Type)> {
        use crate::{
            database::scalar::{array::syntax, infix, literal::lower, postfix},
            ext::ungroup,
        };
        use syn::UnOp;
        let pg = ctx.dialect.is_pg();
        let expr = ungroup(expr);
        match expr {
            syn::Expr::Field(field) => match self.select(field, false)? {
                model::Select::Value(sql, ty, outer) => Ok((sql, Self::datatype(ty, outer, ctx))),
                _ => ext::reject(field, "expected a scalar model field"),
            },
            syn::Expr::Binary(binary) if binary.attrs.is_empty() => infix(binary, self, ctx, None),
            syn::Expr::Unary(unary)
                if unary.attrs.is_empty() && matches!(unary.op, UnOp::Not(_)) =>
            {
                let (sql, ty) = self.test(&unary.expr, ctx)?;
                Ok((database::sql::Sql::from("(NOT ") + sql + ")", ty))
            }
            syn::Expr::Lit(_) | syn::Expr::Unary(_) => lower(expr, ctx, None),
            syn::Expr::Index(index) if index.attrs.is_empty() && pg => {
                use crate::database::scalar::array::access;
                access(self, index, ctx)
            }
            _ if pg && let Some(array) = syntax(expr) => {
                use crate::database::scalar::array::build;
                build(self, array, ctx)
            }
            syn::Expr::Index(_) | syn::Expr::Array(_) if !pg => {
                ext::reject(expr, "offered for PostgreSQL only, write this query as SQL")
            }
            syn::Expr::Path(_) if let Some((sql, ty)) = self.value(expr) => Ok((sql, ty.clone())),
            syn::Expr::Reference(_) | syn::Expr::Path(_) => {
                use crate::database::bindings::capture;
                let (ty, sql) = capture(ctx, expr)?;
                Ok((sql, ty.clone()))
            }
            syn::Expr::Call(call)
                if call.attrs.is_empty()
                    && matches!(ext::ident(&call.func), Some(id) if id == "exists") =>
            {
                use crate::database::compiler::query::{Place, query};
                use syn::parse_quote;
                let arg = ext::one(&call.args, call)?;
                Ok((
                    query(ctx, arg, &self.args, Place::Exists)?.sql,
                    parse_quote!(bool),
                ))
            }
            syn::Expr::MethodCall(call)
                if call.attrs.is_empty()
                    && call.turbofish.is_none()
                    && let Some(value) = postfix(self, ctx, call)? =>
            {
                Ok(value)
            }
            syn::Expr::Call(_) | syn::Expr::MethodCall(_) => {
                use crate::database::scalar::{builtin::native, query, window::apply};
                if let Some(value) = apply(self, expr, ctx)? {
                    return Ok(value);
                }
                if let Some(value) = native(self, expr, ctx)? {
                    return Ok(value);
                }
                query(self, ctx, expr, false)
            }
            _ => ext::reject(expr, "unsupported SQL expression"),
        }
    }

    pub(super) fn test(
        &self,
        expr: &syn::Expr,
        ctx: &mut compiler::Compiler,
    ) -> syn::Result<(database::sql::Sql, syn::Type)> {
        use crate::database::bindings::same;
        let (sql, ty) = self.expr(expr, ctx)?;
        let base = scalar::base(&ty, ctx.dialect);
        ctx.checks.extend(same(&quote::quote!(bool), &base, expr));
        Ok((sql, ty))
    }

    pub(super) fn datatype(
        declared: borrow::Cow<'_, syn::Type>,
        outer: bool,
        ctx: &compiler::Compiler,
    ) -> syn::Type {
        if outer {
            let ty = scalar::base(&declared, ctx.dialect);
            syn::Type::Verbatim(quote::quote!(::core::option::Option<#ty>))
        } else {
            declared.into_owned()
        }
    }

    pub(super) fn fold(
        &self,
        name: &str,
        expr: &syn::Expr,
        ctx: &mut compiler::Compiler,
    ) -> syn::Result<(database::sql::Sql, proc_macro2::TokenStream)> {
        use crate::database::scalar::window::distinct;
        let mut sql = database::sql::Sql::from(name.to_ascii_uppercase()) + "(";
        let arg = match distinct(expr) {
            Some(call) => {
                sql += "DISTINCT ";
                ext::one(&call.args, call)?
            }
            None => expr,
        };
        let (value, operand) = self.expr(arg, ctx)?;
        sql += value;
        sql += ")";
        let kind = match name {
            "count" => return Ok((sql, quote::quote!(i64))),
            "min" | "max" => quote::quote!(Extrema),
            "sum" => quote::quote!(Sum),
            "avg" => quote::quote!(Mean),
            _ => return ext::reject(expr, "unknown aggregate"),
        };
        let dialect = ctx.dialect;
        let operand = scalar::base(&operand, dialect);
        let ty = quote::quote!(<#operand as #dialect::sql::Takes<#dialect::expr::#kind>>::Gives);
        ctx.checks.extend(quote::quote!(let _: #ty;));
        Ok((sql, quote::quote!(::core::option::Option<#ty>)))
    }
}
