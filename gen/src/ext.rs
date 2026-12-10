use proc_macro2::TokenStream;
use quote::{ToTokens, quote};

pub(super) fn unraw(name: &str) -> &str {
    name.strip_prefix("r#").unwrap_or(name)
}

pub(super) fn name(ident: &syn::Ident) -> String {
    let mut name = ident.to_string();
    let prefix = name.len() - unraw(&name).len();
    if prefix != 0 {
        name.replace_range(..prefix, "");
    }
    name
}

pub(super) fn is_plain(name: &syn::PatIdent) -> bool {
    name.attrs.is_empty()
        && name.by_ref.is_none()
        && name.mutability.is_none()
        && name.subpat.is_none()
}

pub(super) fn expr_ident(expr: &syn::Expr) -> Option<&syn::Ident> {
    match expr {
        syn::Expr::Path(path) if path.qself.is_none() && path.attrs.is_empty() => {
            path.path.get_ident()
        }
        _ => None,
    }
}

pub(super) fn referent(ty: &syn::Type) -> &syn::Type {
    match ty {
        syn::Type::Reference(borrow) => &borrow.elem,
        ty => ty,
    }
}

pub(super) fn type_arg<'a, const SINGLE: bool>(
    path: &'a syn::Path,
    name: &str,
) -> Option<&'a syn::Type> {
    let segment = path.segments.pairs().next_back()?.into_value();
    if let syn::PathArguments::AngleBracketed(args) = &segment.arguments
        && (!SINGLE || args.args.len() == 1)
        && let syn::GenericArgument::Type(ty) = args.args.get(0)?
        && segment.ident == name
    {
        Some(ty)
    } else {
        None
    }
}

pub(super) fn list<T: ToTokens>(items: impl DoubleEndedIterator<Item = T>) -> TokenStream {
    items.rfold(quote!(()), |tail, item| quote!((#item, #tail)))
}

pub(super) fn members(input: TokenStream) -> Option<TokenStream> {
    use proc_macro2::{Group, Ident, TokenTree};
    let mut stream = input.into_iter().peekable();
    let mut output = TokenStream::new();
    let mut changed = false;
    while let Some(token) = stream.next() {
        match token {
            TokenTree::Group(group) => {
                let Some(inner) = members(group.stream()) else {
                    output.extend([TokenTree::Group(group)]);
                    continue;
                };
                let mut fixed = Group::new(group.delimiter(), inner);
                fixed.set_span(group.span());
                output.extend([TokenTree::Group(fixed)]);
                changed = true;
            }
            TokenTree::Punct(dot)
                if dot.as_char() == '.'
                    && !matches!(
                        stream.peek(),
                        Some(TokenTree::Ident(_) | TokenTree::Literal(_))
                    )
                    && !matches!(stream.peek(), Some(TokenTree::Punct(p)) if p.as_char() == '.') =>
            {
                let field = Ident::new("__cartel_member", dot.span());
                output.extend([TokenTree::Punct(dot), TokenTree::Ident(field)]);
                changed = true;
            }
            other => output.extend([other]),
        }
    }
    changed.then_some(output)
}
