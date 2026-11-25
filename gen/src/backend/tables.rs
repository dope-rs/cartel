use crate::backend;

pub(crate) trait TableBackend: backend::Backend {
    fn emit_table(
        spec: backend::TableSpec<'_>,
        dialect: &backend::Dialect,
    ) -> syn::Result<proc_macro2::TokenStream>;

    fn derive_table(input: &syn::DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
        let data = match &input.data {
            syn::Data::Struct(data) => data,
            syn::Data::Enum(data) => {
                return Err(syn::Error::new(
                    data.enum_token.span,
                    "Table can only be derived for structs with named fields",
                ));
            }
            syn::Data::Union(data) => {
                return Err(syn::Error::new(
                    data.union_token.span,
                    "Table can only be derived for structs with named fields",
                ));
            }
        };
        let fields = match &data.fields {
            syn::Fields::Named(fields) => &fields.named,
            syn::Fields::Unit => &syn::punctuated::Punctuated::new(),
            syn::Fields::Unnamed(fields) => {
                return Err(syn::Error::new(
                    fields.paren_token.span.open(),
                    "Table can only be derived for structs with named fields",
                ));
            }
        };
        let mut names = input
            .attrs
            .iter()
            .filter(|attr| attr.path().is_ident("table_name"));
        let name = names.next();
        if let Some(dup) = names.next() {
            return Err(syn::Error::new_spanned(
                dup,
                "duplicate table_name attribute",
            ));
        }
        let table = match name {
            Some(attr) => {
                let literal = attr.parse_args::<syn::LitStr>()?;
                let value = literal.value();
                if value.as_bytes().contains(&0) || value.split('.').any(str::is_empty) {
                    return Err(syn::Error::new_spanned(
                        literal,
                        "table name segments must be nonempty and contain no NUL byte",
                    ));
                }
                value
            }
            None => {
                let mut table = String::new();
                for (index, ch) in crate::ext::unraw(&input.ident.to_string())
                    .chars()
                    .enumerate()
                {
                    if ch.is_uppercase() && index > 0 {
                        table.push('_');
                    }
                    table.extend(ch.to_lowercase());
                }
                if !table.ends_with('s') {
                    table.push('s');
                }
                table
            }
        };
        Self::emit_table(
            backend::TableSpec {
                input,
                table_name: table,
                fields,
            },
            &Self::dialect(),
        )
    }
}
