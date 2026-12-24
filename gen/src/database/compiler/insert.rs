use crate::{
    database::{
        self, bindings,
        compiler::{self, scope},
    },
    ext,
};
use syn::punctuated;

pub(super) fn unnest(
    ctx: &mut compiler::Compiler,
    expr: &syn::Expr,
    sql: &mut database::sql::Sql,
    inputs: &mut Vec<scope::Scope<'_>>,
) -> syn::Result<()> {
    use crate::database::compiler::query::function;
    if !ctx.dialect.is_pg() {
        return ext::reject(expr, "SQLite has no unnest, use a select");
    }
    let Some(arg) = function(expr, "unnest") else {
        return ext::reject(expr, "write unnest((ids, values))");
    };
    let syn::Expr::Tuple(tuple) = arg? else {
        return ext::reject(expr, "unnest takes a tuple of array parameters");
    };
    if tuple.elems.is_empty() {
        return ext::reject(tuple, "unnest takes at least one array");
    }
    *sql += "UNNEST(";
    let mut first = None;
    for (i, arg) in tuple.elems.iter().enumerate() {
        use crate::database::bindings::array;
        let (ty, slot) = array(ctx, arg)?;
        inputs.push(scope::Scope::Value(i, ty.clone()));
        ctx.params.slots.even(*first.get_or_insert(slot), slot);
        if i != 0 {
            *sql += ",";
        }
        *sql += database::sql::Sql::param(ctx.dialect, slot);
    }
    *sql += ")";
    Ok(())
}

pub(super) fn keys(
    ctx: &mut compiler::Compiler,
    target: &[scope::Scope<'_>],
    arg: &syn::Expr,
    sql: &mut database::sql::Sql,
) -> syn::Result<Vec<syn::Type>> {
    let (fields, body) = bindings::closure(ctx, arg, target, &[])?;
    let mut types = Vec::new();
    *sql += " (";
    if let syn::Expr::Tuple(tuple) = body {
        if tuple.elems.is_empty() {
            return ext::reject(tuple, "name at least one column");
        }
        for field in &tuple.elems {
            let (name, ty) = fields.field(field)?;
            if !types.is_empty() {
                *sql += ",";
            }
            *sql += name;
            types.push(ty.into_owned());
        }
    } else {
        let (name, ty) = fields.field(body)?;
        *sql += name;
        types.push(ty.into_owned());
    }
    *sql += ")";
    Ok(types)
}

pub(super) fn insert(
    ctx: &mut compiler::Compiler,
    target: &[scope::Scope<'_>],
    args: &punctuated::Punctuated<syn::Expr, syn::Token![,]>,
    at: &syn::Ident,
    conflict: bool,
    sql: &mut database::sql::Sql,
) -> syn::Result<()> {
    use crate::{
        database::bindings::same,
        ext::{one, pair},
    };
    let [table] = target else {
        return ext::reject(at, "insert targets one model");
    };
    if let Some((columns, input)) = pair(args) {
        use crate::ext::ident;
        let types = keys(ctx, target, columns, sql)?;
        if matches!(input, syn::Expr::Call(call) if ident(&call.func).is_some_and(|id| id == "unnest"))
        {
            *sql += " SELECT * FROM ";
            let mut values = Vec::with_capacity(types.len());
            unnest(ctx, input, sql, &mut values)?;
            if values.len() != types.len() {
                return ext::reject(input, "provide one array per insert column");
            }
            for (column, value) in types.iter().zip(values) {
                let ty = value.input();
                ctx.checks.extend(
                    quote::quote!(let _ = <#column as ::core::borrow::Borrow<#ty>>::borrow;),
                );
            }
        } else {
            use crate::database::{compiler::query::Place, row::nest};
            let place = if conflict && !ctx.dialect.is_pg() {
                Place::Upsert
            } else {
                Place::Read
            };
            let query = compiler::query::query(ctx, input, &[], place)?;
            let expected = match types.as_slice() {
                [ty] => quote::quote!(#ty),
                _ => nest(&types),
            };
            ctx.checks.extend(same(&expected, &query.ty, input));
            *sql += " ";
            *sql += query.sql;
        }
        return Ok(());
    }
    let arg = one(args, at)?;
    if matches!(arg, syn::Expr::Path(_)) {
        let Some(model) = table.name() else {
            return ext::reject(arg, "insert targets a model");
        };
        ctx.params.record = Some(model.clone());
        let (ty, _) = ctx.params.capture(arg)?;
        ctx.checks.extend(same(model, ty, arg));
        *sql += " (";
        *sql += database::sql::Sql::column(model, None, None);
        *sql += ") VALUES (";
        *sql += database::sql::Sql::fragment(quote::quote!(#model::VALUES));
    } else {
        use crate::database::compiler::assign::writes;
        let (mut fields, body) = bindings::closure(ctx, arg, target, &[])?;
        fields.target = Some(table);
        let mut values = database::sql::Sql::EMPTY;
        let mut columns = database::sql::Sql::EMPTY;
        writes(ctx, body, &fields, &mut columns, Some(&mut values))?;
        *sql += " (";
        *sql += columns;
        *sql += ") VALUES (";
        *sql += values;
    }
    *sql += ")";
    Ok(())
}
