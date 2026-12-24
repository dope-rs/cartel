use crate::{
    database::{
        self,
        compiler::{self, clause, model},
        sql,
    },
    ext,
};
use std::borrow;

#[derive(Clone, Copy, PartialEq)]
pub(crate) struct Alias(pub(super) usize);

impl Alias {
    pub(super) fn next(outer: &[database::Named<'_>]) -> Self {
        let mut base = 0;
        for (_, _, scope) in outer {
            if let Scope::Model(model::Row((_, alias), _)) = scope {
                base = base.max(alias.0 + 1);
            }
        }
        Self(base)
    }

    pub(super) fn typed<'q>(
        self,
        ctx: &mut compiler::Compiler,
        call: &syn::ExprMethodCall,
    ) -> syn::Result<Scope<'q>> {
        use crate::database::compiler::query::is_plain;
        use syn::GenericArgument;
        let reason = "name one model type with ::<Model>()";
        let Some(types) = &call.turbofish else {
            return ext::reject(call, reason);
        };
        let GenericArgument::Type(syn::Type::Path(path)) = ext::one(&types.args, call)? else {
            return ext::reject(types, reason);
        };
        if path.qself.is_some() || !is_plain(&path.path) {
            return ext::reject(path, reason);
        }
        Ok(self.table(ctx, path.path.clone()))
    }

    pub(crate) fn qualify(self, name: &str) -> String {
        format!("q{}.{name}", self.0)
    }

    pub(super) fn table<'q>(self, ctx: &mut compiler::Compiler, path: syn::Path) -> Scope<'q> {
        use crate::database::compiler::query::key;
        use std::collections::btree_map::Entry;
        let name = if path.is_ident("Self") {
            ctx.owner.clone().into()
        } else {
            path
        };
        if let Some(tables) = &mut ctx.tables.imports
            && let Entry::Vacant(slot) = tables.entry(key(&name))
        {
            slot.insert(name.clone());
        }
        self.bind(model::Row::table(name, ctx.dialect))
    }

    pub(super) fn bind<'q>(self, row: model::Row<model::Model>) -> Scope<'q> {
        Scope::Model(model::Row((borrow::Cow::Owned(row.0), self), row.1))
    }

    pub(super) fn cte<'q>(
        self,
        ctx: &compiler::Compiler,
        expr: &syn::Expr,
    ) -> Option<(Scope<'q>, sql::Sql)> {
        use crate::ext::ident;
        if ctx.tables.ctes.is_empty() {
            return None;
        }
        let name = ext::name(ident(expr)?);
        let row = ctx.tables.ctes.get(&name)?;
        let sql = format!("\"{name}\" AS q{}", self.0);
        Some((self.bind(row.clone()), sql.into()))
    }
}

#[derive(Clone)]
pub(crate) enum Scope<'a> {
    Value(usize, syn::Type),
    Model(model::Row<(borrow::Cow<'a, model::Model>, Alias)>),
}

impl Scope<'_> {
    pub(super) fn name(&self) -> Option<&syn::Path> {
        match self {
            Self::Model(model::Row((own, _), _)) => Some(&own.name),
            Self::Value(..) => None,
        }
    }

    pub(crate) fn input(&self) -> proc_macro2::TokenStream {
        match self {
            Self::Value(_, ty) => quote::quote!(#ty),
            Self::Model(model::Row((own, _), _)) => own.input(None),
        }
    }

    pub(super) fn source(&self) -> syn::Result<sql::Sql> {
        match self {
            Self::Model(model::Row((own, alias), _)) => {
                let name = &own.name;
                Ok(sql::Sql::fragment(quote::quote!(#name::RELATION))
                    + sql::Sql::from(format!(" AS q{}", alias.0)))
            }
            Self::Value(_, ty) => ext::reject(ty, "expected a relation"),
        }
    }

    pub(super) fn project(
        &self,
        out: &mut Vec<sql::Sql>,
        qualify: bool,
    ) -> proc_macro2::TokenStream {
        match self {
            Self::Value(slot, ty) => {
                out.push(sql::Sql::input(*slot));
                quote::quote!(#ty)
            }
            Self::Model(model::Row((own, alias), null)) => {
                own.expand(qualify.then_some(*alias), out);
                let name = own.as_ref();
                if *null == model::Null::Local {
                    quote::quote!(::core::option::Option<#name>)
                } else {
                    quote::quote!(#name)
                }
            }
        }
    }
}

pub(super) fn join(
    ctx: &mut compiler::Compiler,
    (call, kind): (&syn::ExprMethodCall, clause::Side),
    sides: &mut Vec<Scope<'_>>,
    outer: &[database::Named<'_>],
    base: Alias,
    sql: &mut sql::Sql,
) -> syn::Result<()> {
    use crate::{
        database::{bindings::closure, compiler::expr::filter},
        ext::pair,
    };
    let alias = Alias(base.0 + sides.len());
    *sql += match kind {
        clause::Side::Inner => " INNER JOIN ",
        clause::Side::Left => " LEFT JOIN ",
        clause::Side::Right => " RIGHT JOIN ",
        clause::Side::Full => " FULL JOIN ",
        clause::Side::Lateral => " INNER JOIN LATERAL ",
        clause::Side::Outer => " LEFT JOIN LATERAL ",
    };
    let (right, on) = if matches!(kind, clause::Side::Lateral | clause::Side::Outer) {
        use crate::database::compiler::query::{Place, query};
        use syn::Error;
        let Some((arg, on)) = pair(&call.args) else {
            return ext::reject(call, "join_lateral takes a select and an ON condition");
        };
        if call.turbofish.is_some() {
            return ext::reject(call, "the select declares the lateral table");
        }
        let syn::Expr::Closure(cond) = on else {
            return ext::reject(on, "name the joined tables in the ON condition");
        };
        let mut names = Vec::with_capacity(sides.len() + outer.len());
        for (pat, side) in cond.inputs.iter().zip(sides.iter()) {
            use crate::ext::plain;
            let Some(id) = plain(pat) else {
                return ext::reject(pat, "expected a table name");
            };
            names.push((ext::name(id).into(), id, side));
        }
        names.extend_from_slice(outer);
        let input = query(ctx, arg, &names, Place::Bind)?;
        *sql += "(";
        *sql += input.sql;
        *sql += format!(") AS q{}", alias.0).as_str();
        let row = input
            .plan
            .ok_or_else(|| Error::new(call.method.span(), "select a row for a lateral join"))?;
        (alias.bind(row.columns(sql)), on)
    } else if let Some((id, on)) = pair(&call.args)
        && call.turbofish.is_none()
        && let Some((right, relation)) = alias.cte(ctx, id)
    {
        *sql += relation;
        (right, on)
    } else {
        let right = alias.typed(ctx, call)?;
        *sql += right.source()?;
        (right, ext::one(&call.args, call)?)
    };
    sides.push(right);
    let (fields, body) = closure(ctx, on, sides, outer)?;
    *sql += " ON ";
    *sql += filter(ctx, body, &fields)?;
    if let Some((last, left)) = sides.split_last_mut() {
        if matches!(kind, clause::Side::Right | clause::Side::Full) {
            for side in left {
                if let Scope::Model(model::Row(_, null)) = side {
                    *null = model::Null::Local;
                }
            }
        }
        if matches!(
            kind,
            clause::Side::Left | clause::Side::Full | clause::Side::Outer
        ) && let Scope::Model(model::Row(_, null)) = last
        {
            *null = model::Null::Local;
        }
    }
    Ok(())
}
