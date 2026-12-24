use crate::{
    backend,
    database::{compiler, fields, sql},
};
use syn::{spanned::Spanned as _, token};

fn borrow(source: &syn::Type, target: &syn::Type, at: &syn::Expr) -> proc_macro2::TokenStream {
    let cast = token::As(at.span());
    quote::quote!(let _ = <#source #cast ::core::borrow::Borrow<#target>>::borrow;)
}

fn nullable(
    dialect: backend::Dialect,
    target: &syn::Type,
    source: &syn::Type,
    at: &syn::Expr,
) -> proc_macro2::TokenStream {
    use quote::quote_spanned;
    let path = quote::quote!(#dialect::sql);
    quote_spanned! {at.span()=>
        assert!(
            !<<#target as #path::Input>::Null as #path::Presence>::REQUIRED
                || <<#source as #path::Input>::Null as #path::Presence>::REQUIRED,
            "this value may be NULL and the column may not"
        );
    }
}

pub(super) fn writes(
    ctx: &mut compiler::Compiler<'_>,
    expr: &syn::Expr,
    fields: &fields::Fields<'_>,
    columns: &mut sql::Sql,
    mut values: Option<&mut sql::Sql>,
) -> syn::Result<()> {
    use crate::ext::reject;
    if let syn::Expr::Tuple(tuple) = expr {
        if !tuple.attrs.is_empty() || tuple.elems.is_empty() {
            return reject(tuple, "expected at least one assignment");
        }
        for item in &tuple.elems {
            writes(ctx, item, fields, columns, values.as_deref_mut())?;
        }
        return Ok(());
    }
    if let syn::Expr::Block(block) = expr
        && block.attrs.is_empty()
        && block.label.is_none()
        && !block.block.stmts.is_empty()
    {
        for stmt in &block.block.stmts {
            use syn::Stmt;
            let Stmt::Expr(write, _) = stmt else {
                return reject(stmt, "expected a field assignment");
            };
            writes(ctx, write, fields, columns, values.as_deref_mut())?;
        }
        return Ok(());
    }
    let (target, rhs) = match expr {
        syn::Expr::Assign(assign) if assign.attrs.is_empty() => (&*assign.left, &*assign.right),
        _ => return reject(expr, "expected a field assignment"),
    };
    let (field, ty) = fields.field(target)?;
    let value = operand(ctx, &ty, rhs, fields)?;
    let comma = if columns.is_empty() { "" } else { "," };
    *columns += comma;
    *columns += field;
    if let Some(values) = values {
        *values += comma;
        *values += value;
    } else {
        *columns += " = ";
        *columns += value;
    }
    Ok(())
}

fn operand(
    ctx: &mut compiler::Compiler<'_>,
    ty: &syn::Type,
    at: &syn::Expr,
    fields: &fields::Fields<'_>,
) -> syn::Result<sql::Sql> {
    use crate::{
        database::{
            bindings::{member, same},
            scalar::{array::syntax, base},
        },
        ext::ungroup,
    };
    use syn::UnOp;
    let dialect = ctx.dialect;
    let expr = ungroup(at);
    if let Some((sql, value)) = member(ctx, expr, ty) {
        ctx.checks.extend(nullable(dialect, ty, &value, expr));
        return Ok(sql);
    }
    let (sql, actual) = match expr {
        syn::Expr::Path(_) if let Some((sql, item)) = fields.value(expr) => {
            ctx.checks.extend(borrow(ty, item, expr));
            return Ok(sql);
        }
        syn::Expr::Unary(unary) if matches!(unary.op, UnOp::Not(_)) => fields.expr(expr, ctx)?,
        syn::Expr::Lit(_) | syn::Expr::Unary(_) => {
            use crate::database::scalar::literal::lower;
            return Ok(lower(expr, ctx, Some(ty))?.0);
        }
        syn::Expr::Binary(binary) if binary.attrs.is_empty() => {
            use crate::database::scalar::infix;
            infix(binary, fields, ctx, Some(ty))?
        }
        syn::Expr::Field(_)
        | syn::Expr::Call(_)
        | syn::Expr::MethodCall(_)
        | syn::Expr::Index(_) => fields.expr(expr, ctx)?,
        _ if let Some(array) = syntax(expr) => {
            if dialect.is_pg() {
                use crate::database::scalar::array::build;
                build(fields, array, ctx)?
            } else {
                fields.expr(expr, ctx)?
            }
        }
        _ => {
            use crate::database::bindings::capture;
            let (param, sql) = capture(ctx, expr)?;
            let types = borrow(&base(ty, dialect), &base(param, dialect), expr);
            let null = nullable(dialect, ty, param, expr);
            ctx.checks.extend(quote::quote!(#types #null));
            return Ok(sql);
        }
    };
    let types = same(&base(ty, dialect), &base(&actual, dialect), expr);
    let null = nullable(dialect, ty, &actual, expr);
    ctx.checks.extend(quote::quote!(#types #null));
    Ok(sql)
}
