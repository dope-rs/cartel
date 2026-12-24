use crate::{
    database::{
        self,
        compiler::{self, model},
        sql,
    },
    ext,
};

#[derive(Clone, Copy)]
pub(super) enum Level {
    Output,
    Tuple,
    Field,
}

pub(super) fn project(
    ctx: &mut compiler::Compiler<'_>,
    fields: &database::fields::Fields<'_>,
    expr: &syn::Expr,
    columns: &mut Vec<sql::Sql>,
    level: Level,
) -> syn::Result<(proc_macro2::TokenStream, Option<model::Row<model::Model>>)> {
    use crate::{database::compiler::model::Select, ext::ident};
    let expr = ext::ungroup(expr);
    let member = matches!(level, Level::Field);
    let scope = match expr {
        syn::Expr::Tuple(_) | syn::Expr::Struct(_) => {
            use crate::{database::row::declare, ext::reject};
            let reason = "expected a nonempty tuple or complete struct literal";
            let mut ids = Vec::new();
            let (tag, items): (_, Vec<_>) = match expr {
                syn::Expr::Tuple(t) if t.attrs.is_empty() && !t.elems.is_empty() => {
                    (None, t.elems.iter().collect())
                }
                syn::Expr::Struct(s)
                    if s.attrs.is_empty()
                        && s.qself.is_none()
                        && s.dot2_token.is_none()
                        && !s.fields.is_empty() =>
                {
                    ids.reserve(s.fields.len());
                    let mut items = Vec::with_capacity(s.fields.len());
                    for field in &s.fields {
                        use syn::Member;
                        let Member::Named(id) = &field.member else {
                            return reject(field, "expected a named field");
                        };
                        if !field.attrs.is_empty() {
                            return reject(field, "expected a plain field");
                        }
                        ids.push(id.clone());
                        items.push(&field.expr);
                    }
                    (Some(&s.path), items)
                }
                _ => return reject(expr, reason),
            };
            let mut types = Vec::with_capacity(items.len());
            let mut children = Vec::with_capacity(items.len());
            let inner = if member || tag.is_some() {
                Level::Field
            } else {
                Level::Tuple
            };
            for item in items {
                use syn::Type;
                let (ty, child) = project(ctx, fields, item, columns, inner)?;
                children.push(child);
                types.push(Type::Verbatim(ty));
            }
            let bound = !matches!(level, Level::Output)
                || tag.is_some_and(|path| fields.args.iter().any(|arg| arg.2.name() == Some(path)));
            return Ok(declare(ctx, tag, bound, ids, types, children));
        }
        syn::Expr::Path(_)
            if let Some(id) = ident(expr)
                && let Some(scope) = fields.argument(id) =>
        {
            use std::borrow::Cow;
            Cow::Borrowed(scope)
        }
        syn::Expr::Field(field) => match fields.select(field, false)? {
            Select::Row(scope) => scope,
            Select::Value(sql, ty, outer) => {
                columns.push(sql);
                let ty = database::fields::Fields::datatype(ty, outer, ctx);
                return Ok((quote::quote!(#ty), None));
            }
        },
        _ => {
            let (sql, ty) = fields.expr(expr, ctx)?;
            columns.push(sql);
            let ty = match expr {
                syn::Expr::Path(_) => quote::quote!(<#ty as ::std::borrow::ToOwned>::Owned),
                _ => quote::quote!(#ty),
            };
            return Ok((ty, None));
        }
    };
    Ok((
        scope.project(columns, fields.scoped),
        model::Row::project(&scope),
    ))
}

pub(super) fn filter(
    ctx: &mut compiler::Compiler<'_>,
    expr: &syn::Expr,
    fields: &database::fields::Fields<'_>,
) -> syn::Result<sql::Sql> {
    use crate::database::scalar::Op;
    if let syn::Expr::Binary(binary) = ext::ungroup(expr)
        && binary.attrs.is_empty()
        && let Some(op) = Op::compare(&binary.op)
    {
        use crate::database::scalar::pair;
        return Ok(pair(fields, ctx, &binary.left, op, &binary.right, None)?.0);
    }
    Ok(fields.test(expr, ctx)?.0)
}
