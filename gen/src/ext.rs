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
