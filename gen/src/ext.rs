use syn::punctuated;

pub(crate) fn reject<T>(at: impl quote::ToTokens, reason: &str) -> syn::Result<T> {
    use syn::Error;
    Err(Error::new_spanned(at, reason))
}

pub(crate) fn one<'a, T, P>(
    args: &'a punctuated::Punctuated<T, P>,
    at: &impl quote::ToTokens,
) -> syn::Result<&'a T> {
    let mut args = args.iter();
    match (args.next(), args.next()) {
        (Some(arg), None) => Ok(arg),
        _ => reject(at, "expected one argument"),
    }
}

pub(crate) fn pair<T, P>(args: &punctuated::Punctuated<T, P>) -> Option<(&T, &T)> {
    let mut args = args.iter();
    let pair = (args.next()?, args.next()?);
    args.next().is_none().then_some(pair)
}

pub(crate) fn name(ident: &syn::Ident) -> String {
    use syn::ext::IdentExt as _;
    ident.unraw().to_string()
}

pub(crate) fn plain(pat: &syn::Pat) -> Option<&syn::Ident> {
    let syn::Pat::Ident(id) = pat else {
        return None;
    };
    (id.attrs.is_empty() && id.by_ref.is_none() && id.mutability.is_none() && id.subpat.is_none())
        .then_some(&id.ident)
}

pub(crate) fn shared(borrow: &syn::ExprReference) -> Option<&syn::Expr> {
    (borrow.attrs.is_empty() && borrow.mutability.is_none()).then_some(&borrow.expr)
}

pub(crate) fn ident(expr: &syn::Expr) -> Option<&syn::Ident> {
    match expr {
        syn::Expr::Path(path) if path.qself.is_none() && path.attrs.is_empty() => {
            path.path.get_ident()
        }
        _ => None,
    }
}

pub(crate) fn ungroup(mut expr: &syn::Expr) -> &syn::Expr {
    loop {
        expr = match expr {
            syn::Expr::Paren(group) if group.attrs.is_empty() => &group.expr,
            syn::Expr::Group(group) if group.attrs.is_empty() => &group.expr,
            _ => return expr,
        };
    }
}

pub(crate) fn body(closure: &syn::ExprClosure) -> &syn::Expr {
    use syn::Stmt;
    let mut body = ungroup(&closure.body);
    while let syn::Expr::Block(block) = body
        && block.attrs.is_empty()
        && block.label.is_none()
        && let [Stmt::Expr(tail, None)] = block.block.stmts.as_slice()
    {
        body = ungroup(tail);
    }
    body
}

pub(crate) fn referent(ty: &syn::Type) -> &syn::Type {
    match ty {
        syn::Type::Reference(borrow) => &borrow.elem,
        ty => ty,
    }
}

pub(crate) fn is_byte(ty: &syn::Type) -> bool {
    matches!(ty, syn::Type::Path(path) if path.path.is_ident("u8"))
}

pub(crate) fn inner<'a>(ty: &'a syn::Type, name: &str) -> Option<&'a syn::Type> {
    use syn::{GenericArgument, PathArguments};
    let syn::Type::Path(path) = ty else {
        return None;
    };
    let last = path.path.segments.last()?;
    if let PathArguments::AngleBracketed(args) = &last.arguments
        && args.args.len() == 1
        && let Some(GenericArgument::Type(ty)) = args.args.first()
        && last.ident == name
    {
        Some(ty)
    } else {
        None
    }
}
