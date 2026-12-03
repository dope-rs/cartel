extern crate proc_macro;

mod backend;
mod database;
mod dialect;
mod ext;

fn database(dialect: database::Dialect, input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let source = syn::parse_macro_input!(input as syn::File);
    if let Some(attr) = source.attrs.first() {
        return syn::Error::new_spanned(
            attr,
            "database input contains declarations, not inner attributes",
        )
        .to_compile_error()
        .into();
    }
    match database::expand(dialect, source.items) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

#[proc_macro]
pub fn pg_database(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    database(database::Dialect::Postgres, input)
}

#[proc_macro]
pub fn sqlite_database(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    database(database::Dialect::Sqlite, input)
}
