use crate::database::{
    Dialect,
    bindings::{Bindings, same, ungroup},
    fields::{Fields, function, some_type},
};
use quote::quote;

pub(super) mod array;
mod builtin;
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

fn signature(
    binds: &mut Bindings,
    expr: &syn::Expr,
    name: &syn::Ident,
    args: &[syn::Type],
    output: &syn::Type,
) -> syn::Result<()> {
    let written = match expr {
        syn::Expr::Call(call) => match &*call.func {
            syn::Expr::Path(path) => {
                path.path
                    .segments
                    .last()
                    .and_then(|last| match &last.arguments {
                        syn::PathArguments::AngleBracketed(types) => Some(types),
                        _ => None,
                    })
            }
            _ => None,
        },
        syn::Expr::MethodCall(call) => call.turbofish.as_ref(),
        _ => None,
    };
    let generics = if let Some(written) = written {
        let mut types = Vec::new();
        for arg in &written.args {
            let syn::GenericArgument::Type(ty) = arg else {
                return Err(syn::Error::new_spanned(arg, "expected an expression type"));
            };
            let ty = crate::ext::referent(ty);
            types.push(quote!(#ty));
        }
        let op = crate::ext::name(name);
        if matches!(op.as_str(), "floor" | "ceil" | "round" | "sqrt" | "power")
            && types.len() == args.len() + 1
            && let Some(result) = types.pop()
        {
            binds.checks.extend(same(output, &result, expr));
        } else if op == "coalesce" && types.len() == 1 {
            types.push(quote!(_));
        } else if matches!(expr, syn::Expr::MethodCall(_)) && args.len() == types.len() + 1 {
            types.insert(0, quote!(_));
        }
        quote!(::<#(#types),*>)
    } else {
        quote!()
    };
    let inputs = args.iter().map(base);
    let receiver = args
        .first()
        .map(base)
        .unwrap_or_else(|| syn::parse_quote!(()));
    let dialect = quote!(::cartel_pg::expr::Dialect<#receiver>);
    let names: Vec<_> = (0..args.len())
        .map(|i| quote::format_ident!("operand{i}"))
        .collect();
    binds.checks.extend(quote!(
        let _ = |dialect: #dialect, #(#names: &#inputs),*| -> #output {
            dialect.#name #generics (#(#names),*)
        };
    ));
    Ok(())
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
            let ty = match fields.operand(recv, binds) {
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

pub(super) fn native(
    fields: &Fields<'_>,
    expr: &syn::Expr,
    binds: &mut Bindings,
) -> syn::Result<Option<(String, syn::Type)>> {
    if !matches!(binds.dialect, Dialect::Postgres) {
        return Ok(None);
    }
    let (name, receiver, args) = match ungroup(expr) {
        syn::Expr::Call(call) if call.attrs.is_empty() => {
            let syn::Expr::Path(path) = &*call.func else {
                return Ok(None);
            };
            let Some(last) = function(path) else {
                return Ok(None);
            };
            if matches!(last.arguments, syn::PathArguments::Parenthesized(_)) {
                return Ok(None);
            }
            (&last.ident, None, &call.args)
        }
        syn::Expr::MethodCall(call) if call.attrs.is_empty() => {
            (&call.method, Some(call.receiver.as_ref()), &call.args)
        }
        _ => return Ok(None),
    };
    builtin::lower(fields, binds, expr, name, receiver, args)
}

pub(super) fn arithmetic(
    binary: &syn::ExprBinary,
    fields: &Fields<'_>,
    binds: &mut Bindings,
    expected: Option<&syn::Type>,
) -> syn::Result<(String, syn::Type)> {
    let (op, bound) = match binary.op {
        syn::BinOp::Add(_) => ("+", quote!(Add)),
        syn::BinOp::Sub(_) => ("-", quote!(Sub)),
        syn::BinOp::Mul(_) => ("*", quote!(Mul)),
        syn::BinOp::Div(_) => ("/", quote!(Div)),
        syn::BinOp::Rem(_) => ("%", quote!(Rem)),
        _ => return Err(syn::Error::new_spanned(binary.op, "expected arithmetic")),
    };
    let left = (&*binary.left, literal::is_contextual(&binary.left));
    let right = (&*binary.right, literal::is_contextual(&binary.right));
    let reverse = left.1 && !right.1;
    let ((first, a_lit), (second, b_lit)) = if reverse {
        (right, left)
    } else {
        (left, right)
    };
    let (head, lhs) = if let Some(ty) = expected
        && a_lit
    {
        (binds.operand(ty, first, fields)?, ty.clone())
    } else {
        fields.operand(first, binds)?
    };
    let ty = basis(&lhs, binds.dialect);
    let (tail, rhs) = if b_lit {
        (binds.operand(&ty, second, fields)?, ty.clone())
    } else {
        fields.operand(second, binds)?
    };
    binds
        .checks
        .extend(same(&ty, &basis(&rhs, binds.dialect), second));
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
        Dialect::Sqlite if some_type(&lhs).is_some() || some_type(&rhs).is_some() => {
            syn::parse_quote!(::core::option::Option<#ty>)
        }
        Dialect::Sqlite => ty,
    };
    Ok((format!("({left} {op} {right})"), result))
}
