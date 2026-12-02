extern crate proc_macro;

mod backend;
mod database;
mod dialect;
mod ext;

fn database(
    dialect: database::Dialect,
    attrs: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    let module = syn::parse_macro_input!(input as syn::ItemMod);
    match database::expand(dialect, attrs.into(), module) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

#[proc_macro_attribute]
pub fn pg_database(
    attrs: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    database(database::Dialect::Postgres, attrs, input)
}

#[proc_macro_attribute]
pub fn sqlite_database(
    attrs: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    database(database::Dialect::Sqlite, attrs, input)
}
