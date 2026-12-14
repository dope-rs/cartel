use crate::database::{
    Dialect,
    bindings::{Bindings, same, ungroup},
    fields::{Fields, some_type},
    sql::Sql,
};
use quote::{quote, quote_spanned};

pub(super) mod array;
pub(super) mod builtin;
pub(super) mod literal;

pub(super) fn base(ty: &syn::Type) -> syn::Type {
    syn::parse_quote!(<#ty as ::cartel_pg::expr::input::Input>::Base)
}

pub(super) fn basis(ty: &syn::Type, dialect: Dialect) -> syn::Type {
    match dialect {
        Dialect::Postgres => base(ty),
        Dialect::Sqlite => some_type(ty).unwrap_or(ty).clone(),
    }
}

fn result(ty: syn::Type, inputs: &[syn::Type], coalesce: bool) -> syn::Type {
    let Some((first, rest)) = inputs.split_first() else {
        return ty;
    };
    if some_type(&ty).is_some() {
        return ty;
    }
    let root = quote!(::cartel_pg::expr::input);
    let join = if coalesce { quote!(And) } else { quote!(Or) };
    let mut null = quote!(<#first as #root::Input>::Null);
    for other in rest {
        null = quote!(<#null as #root::Presence>::#join<<#other as #root::Input>::Null>);
    }
    syn::parse_quote!(<#null as #root::Presence>::Wrap<#ty>)
}

pub(super) fn rejected(
    fields: &Fields<'_>,
    binds: &mut Bindings,
    expr: &syn::Expr,
    error: syn::Error,
) -> syn::Error {
    if matches!(binds.dialect, Dialect::Postgres) {
        let dialect = quote!(::cartel_pg::expr::Dialect);
        let member = match expr {
            syn::Expr::MethodCall(call) => Some((&*call.receiver, &call.dot_token, &call.method)),
            syn::Expr::Field(field) => match &field.member {
                syn::Member::Named(name) => Some((&*field.base, &field.dot_token, name)),
                _ => None,
            },
            _ => None,
        };
        if let Some((recv, dot, name)) = member {
            let ty = match fields.expression::<true>(ungroup(recv), binds) {
                Ok((_, ty)) => base(&ty),
                Err(_) => syn::parse_quote!(_),
            };
            binds
                .checks
                .extend(quote!(let _ = |sql: #dialect<#ty>| { sql #dot #name() };));
        } else {
            let path = match expr {
                syn::Expr::Call(call) => &*call.func,
                expr => expr,
            };
            if let syn::Expr::Path(path) = path
                && let Some(last) = path.path.segments.last()
            {
                let name = &last.ident;
                binds.checks.extend(quote!(let _ = #dialect::<_>::#name;));
            }
        }
    }
    error
}

pub(super) fn arithmetic(
    binary: &syn::ExprBinary,
    fields: &Fields<'_>,
    binds: &mut Bindings,
    expected: Option<&syn::Type>,
) -> syn::Result<(Sql, syn::Type)> {
    let (op, bound) = match binary.op {
        syn::BinOp::Add(_) => ("+", quote!(Add)),
        syn::BinOp::Sub(_) => ("-", quote!(Sub)),
        syn::BinOp::Mul(_) => ("*", quote!(Mul)),
        syn::BinOp::Div(token) => ("/", quote_spanned!(token.span=> Div)),
        syn::BinOp::Rem(token) => ("%", quote_spanned!(token.span=> Rem)),
        _ => return Err(syn::Error::new_spanned(binary.op, "expected arithmetic")),
    };
    let left = literal::Literal::new(&binary.left);
    let right = literal::Literal::new(&binary.right);
    let lhs_lit = left.is_inferred();
    let rhs_lit = right.is_inferred();
    let reverse = lhs_lit && !rhs_lit;
    let divisor =
        (matches!(binds.dialect, Dialect::Sqlite) && matches!(op, "/" | "%")).then_some(op == "%");
    let ((first, head_op), (second, tail_op), at) = if reverse {
        ((right, divisor), (left, None), &binary.left)
    } else {
        ((left, None), (right, divisor), &binary.right)
    };
    let head_ty = if lhs_lit && rhs_lit { expected } else { None };
    let (head, lhs, head_ok) = first.operand(fields, binds, head_ty, head_op)?;
    let ty = basis(&lhs, binds.dialect);
    let tail_ty = (lhs_lit || rhs_lit).then_some(&ty);
    let (tail, rhs, tail_ok) = second.operand(fields, binds, tail_ty, tail_op)?;
    binds
        .checks
        .extend(same(&ty, &basis(&rhs, binds.dialect), at));
    let bound = match (binds.dialect, op) {
        (Dialect::Postgres, "%") => quote!(::cartel_pg::expr::builtin::Integer),
        (Dialect::Postgres, _) => quote!(::cartel_pg::expr::builtin::Number),
        _ => quote!(::core::ops::#bound<Output = T>),
    };
    binds.checks.extend(quote! {
        { fn admits<T: #bound>() {} let _ = admits::<#ty>; }
    });
    let (left, right) = if reverse { (tail, head) } else { (head, tail) };
    let result = match binds.dialect {
        Dialect::Postgres => result(ty, &[lhs, rhs], false),
        Dialect::Sqlite
            if some_type(&lhs).is_some()
                || some_type(&rhs).is_some()
                || divisor.is_some() && !head_ok && !tail_ok =>
        {
            syn::parse_quote!(::core::option::Option<#ty>)
        }
        Dialect::Sqlite => ty,
    };
    Ok((Sql::from("(") + left + " " + op + " " + right + ")", result))
}
