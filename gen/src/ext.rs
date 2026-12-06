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

pub(super) fn list<T: ToTokens>(items: impl DoubleEndedIterator<Item = T>) -> TokenStream {
    items.rfold(quote!(()), |tail, item| quote!((#item, #tail)))
}
