use crate::{
    database::{self, compiler, fields},
    ext,
};

pub(crate) fn apply(
    fields: &fields::Fields<'_>,
    expr: &syn::Expr,
    ctx: &mut compiler::Compiler,
) -> syn::Result<Option<(database::sql::Sql, syn::Type)>> {
    use crate::{database::fields::FOLDS, ext::one};
    let (body, over) = match expr {
        syn::Expr::MethodCall(call)
            if call.method == "over" && call.attrs.is_empty() && call.turbofish.is_none() =>
        {
            (ext::ungroup(&call.receiver), Some(call))
        }
        _ => (expr, None),
    };
    let (body, filter) = match body {
        syn::Expr::MethodCall(call)
            if call.method == "filter" && call.attrs.is_empty() && call.turbofish.is_none() =>
        {
            (ext::ungroup(&call.receiver), Some(call))
        }
        _ => (body, None),
    };
    let syn::Expr::Call(fun) = body else {
        return Ok(None);
    };
    let Some(id) = ext::ident(&fun.func) else {
        return Ok(None);
    };
    let name = ext::name(id);
    let dialect = ctx.dialect;
    let (mut sql, ty) = match name.as_str() {
        "row_number" | "rank" | "dense_rank"
            if filter.is_none() && over.is_some() && fun.args.is_empty() =>
        {
            (
                database::sql::Sql::from(name.to_ascii_uppercase()) + "()",
                quote::quote!(i64),
            )
        }
        "lag" | "lead" if filter.is_none() && over.is_some() => {
            let mut args = fun.args.iter();
            let Some(value) = args.next() else {
                return ext::reject(fun, "lag and lead take a value and an optional offset");
            };
            use crate::database::scalar::base;
            let (value, ty) = fields.expr(value, ctx)?;
            let mut sql = database::sql::Sql::from(name.to_ascii_uppercase()) + "(" + value;
            if let Some(offset) = args.next() {
                use crate::database::bindings;
                sql += ",";
                sql += bindings::count(ctx, offset, true)?;
            }
            if let Some(extra) = args.next() {
                return ext::reject(extra, "lag and lead take a value and an optional offset");
            }
            let cell = base(&ty, dialect);
            (sql + ")", quote::quote!(::core::option::Option<#cell>))
        }
        "count" if fun.args.is_empty() => database::fields::count(),
        name if FOLDS.contains(&name) => {
            let arg = one(&fun.args, fun)?;
            if over.is_some() && distinct(arg).is_some() {
                return ext::reject(
                    arg,
                    "DISTINCT is not available inside a window, select distinct rows first",
                );
            }
            fields.fold(name, arg, ctx)?
        }
        _ => return Ok(None),
    };
    if let Some(call) = filter {
        let cond = one(&call.args, call)?;
        let (value, _) = fields.test(cond, ctx)?;
        sql += " FILTER (WHERE ";
        sql += value;
        sql += ")";
    }
    if let Some(over) = over {
        sql += " OVER (";
        if !over.args.is_empty() {
            let spec = ext::ungroup(one(&over.args, over)?);
            let (head, tail) = match spec {
                syn::Expr::MethodCall(m)
                    if m.method == "order_by" && m.attrs.is_empty() && m.turbofish.is_none() =>
                {
                    (ext::ungroup(&m.receiver), Some(one(&m.args, m)?))
                }
                _ => (spec, None),
            };
            let reason = "write partition_by(value).order_by(value) or order_by(value)";
            let syn::Expr::Call(clause) = head else {
                return ext::reject(head, reason);
            };
            let Some(id) = ext::ident(&clause.func) else {
                return ext::reject(head, reason);
            };
            let arg = one(&clause.args, clause)?;
            if id == "partition_by" {
                sql += "PARTITION BY ";
                list(fields, ctx, arg, false, None, &mut sql)?;
                if let Some(order) = tail {
                    sql += " ORDER BY ";
                    list(fields, ctx, order, true, None, &mut sql)?;
                }
            } else if id == "order_by" && tail.is_none() {
                sql += "ORDER BY ";
                list(fields, ctx, arg, true, None, &mut sql)?;
            } else {
                return ext::reject(head, reason);
            }
        }
        sql += ")";
    }
    Ok(Some((sql, syn::Type::Verbatim(ty))))
}

pub(crate) fn distinct(expr: &syn::Expr) -> Option<&syn::ExprCall> {
    match ext::ungroup(expr) {
        syn::Expr::Call(call) if matches!(ext::ident(&call.func), Some(id) if id == "distinct") => {
            Some(call)
        }
        _ => None,
    }
}

pub(crate) fn list(
    fields: &fields::Fields<'_>,
    ctx: &mut compiler::Compiler,
    expr: &syn::Expr,
    order: bool,
    set: Option<&[database::sql::Sql]>,
    sql: &mut database::sql::Sql,
) -> syn::Result<()> {
    let expr = ext::ungroup(expr);
    if let syn::Expr::Tuple(tuple) = expr {
        if tuple.elems.is_empty() {
            return ext::reject(tuple, "this clause needs at least one expression");
        }
        for (index, item) in tuple.elems.iter().enumerate() {
            if index != 0 {
                *sql += ",";
            }
            list(fields, ctx, item, order, set, sql)?;
        }
    } else if order {
        let (value, suffix) = ordering(fields, ctx, expr)?;
        *sql += match set {
            Some(columns) => {
                use crate::database::sql::ordinal;
                ordinal(columns, &value, expr, ctx.dialect)?
            }
            None => value,
        };
        *sql += suffix;
    } else {
        *sql += fields.expr(expr, ctx)?.0;
    }
    Ok(())
}

fn ordering(
    fields: &fields::Fields<'_>,
    ctx: &mut compiler::Compiler,
    expr: &syn::Expr,
) -> syn::Result<(database::sql::Sql, database::sql::Sql)> {
    use syn::ExprMethodCall;
    fn postfix(expr: &syn::Expr) -> Option<&ExprMethodCall> {
        let syn::Expr::MethodCall(call) = ext::ungroup(expr) else {
            return None;
        };
        (call.attrs.is_empty() && call.args.is_empty() && call.turbofish.is_none()).then_some(call)
    }
    let (expr, nulls) = match postfix(expr) {
        Some(call) if call.method == "nulls_first" => (&*call.receiver, Some(" NULLS FIRST")),
        Some(call) if call.method == "nulls_last" => (&*call.receiver, Some(" NULLS LAST")),
        _ => (expr, None),
    };
    let (expr, order) = match postfix(expr) {
        Some(call) if call.method == "asc" => (&*call.receiver, " ASC"),
        Some(call) if call.method == "desc" => (&*call.receiver, " DESC"),
        _ => (expr, ""),
    };
    let (value, ty) = fields.expr(expr, ctx)?;
    let mut suffix = database::sql::Sql::from(order);
    if let Some(nulls) = nulls {
        suffix += nulls;
    } else if !ctx.dialect.is_pg() {
        let dialect = ctx.dialect;
        let nulls = if order == " DESC" {
            " NULLS FIRST"
        } else {
            " NULLS LAST"
        };
        suffix += database::sql::Sql::fragment(quote::quote!(
            if <<#ty as #dialect::sql::Input>::Null as #dialect::sql::Presence>::REQUIRED { "" } else { #nulls }
        ));
    }
    Ok((value, suffix))
}
