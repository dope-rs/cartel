mod backend;
mod builtins;
mod database;
mod each;
mod ext;
mod redis;
mod rows;
mod sig;

/// `pg::Table`: a struct is a row of a table, its fields are the columns
///
/// ```
/// #[derive(pg::Table)]
/// #[table("people")]
/// struct Person {
///     id: i64,
///     name: String,
///     #[column("born")]
///     birth: Option<i32>,
/// }
/// ```
#[proc_macro_derive(Table, attributes(table, column))]
pub fn table(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(database::table::derive(
        input,
        false,
        backend::Dialect::Postgres,
    ))
}

/// `pg::Columns`: columns that a table holds under a prefix, and others hold as well
///
/// ```
/// #[derive(pg::Columns)]
/// struct Home {
///     street: String,
///     town: String,
/// }
///
/// #[derive(pg::Table)]
/// struct Person {
///     id: i64,
///     #[column(prefix = "home_")]
///     home: Home,
/// }
/// ```
#[proc_macro_derive(Columns, attributes(column))]
pub fn columns(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(database::table::derive(
        input,
        true,
        backend::Dialect::Postgres,
    ))
}

/// `pg::queries`: each function is a statement, built or written as SQL, and its type is the answer
///
/// ```
/// # #[derive(pg::Table)]
/// # struct Task { id: i64, title: String }
/// #[pg::queries]
/// impl Task {
///     fn find(id: i64) -> Option<Self> {
///         Self::select().filter(|task| task.id == id)
///     }
///
///     fn rename(id: i64, title: &str) {
///         "UPDATE tasks SET title = $2 WHERE id = $1"
///     }
/// }
/// ```
#[proc_macro_attribute]
pub fn queries(
    args: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    use crate::backend::postgres::most;
    let most = syn::parse_macro_input!(args with most);
    emit(database::expand(backend::Dialect::Postgres, input, most))
}

/// `pg::catalog`: the models whose statements one database prepares
///
/// ```
/// # #[derive(pg::Table)]
/// # struct Task { id: i64 }
/// # #[pg::queries]
/// # impl Task { fn count() -> i64 { "SELECT count(*) FROM tasks" } }
/// # #[derive(pg::Table)]
/// # struct User { id: i64 }
/// # #[pg::queries]
/// # impl User { fn count() -> i64 { "SELECT count(*) FROM users" } }
/// #[pg::catalog(Task, User)]
/// struct Shop;
/// ```
#[proc_macro_attribute]
pub fn catalog(
    args: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    emit(database::catalog(backend::Dialect::Postgres, args, input))
}

/// `sqlite::Table`: a struct is a row of a table, its fields are the columns
///
/// ```
/// #[derive(sqlite::Table)]
/// #[table("people")]
/// struct Person {
///     id: i64,
///     name: String,
///     #[column("born")]
///     birth: Option<i64>,
/// }
/// ```
#[proc_macro_derive(Relation, attributes(table, column))]
pub fn relation(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(database::table::derive(
        input,
        false,
        backend::Dialect::Sqlite,
    ))
}

/// `sqlite::Columns`: columns that a table holds under a prefix, and others hold as well
///
/// ```
/// #[derive(sqlite::Columns)]
/// struct Home {
///     street: String,
///     town: String,
/// }
///
/// #[derive(sqlite::Table)]
/// struct Person {
///     id: i64,
///     #[column(prefix = "home_")]
///     home: Home,
/// }
/// ```
#[proc_macro_derive(Fields, attributes(column))]
pub fn fields(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    emit(database::table::derive(
        input,
        true,
        backend::Dialect::Sqlite,
    ))
}

/// `sqlite::queries`: each function is a statement, and one model states the version of the file
///
/// ```
/// # #[derive(sqlite::Table)]
/// # struct Task { id: i64, title: String }
/// #[sqlite::queries(user_version = 1, migrations = &[(0, &[
///     "CREATE TABLE tasks(id INTEGER PRIMARY KEY, title TEXT NOT NULL) STRICT",
/// ])])]
/// impl Task {
///     fn find(id: i64) -> Option<Self> {
///         Self::select().filter(|task| task.id == id)
///     }
///
///     fn rename(id: i64, title: &str) {
///         "UPDATE tasks SET title = $2 WHERE id = $1"
///     }
/// }
/// ```
#[proc_macro_attribute]
pub fn sql(
    args: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    use crate::backend::sqlite::schema;
    let schema = syn::parse_macro_input!(args with schema);
    emit(database::expand(backend::Dialect::Sqlite, input, schema))
}

/// `sqlite::catalog`: the models whose statements one file prepares
///
/// ```
/// # #[derive(sqlite::Table)]
/// # struct Task { id: i64 }
/// # #[sqlite::queries]
/// # impl Task { fn count() -> i64 { "SELECT count(*) FROM tasks" } }
/// # #[derive(sqlite::Table)]
/// # struct User { id: i64 }
/// # #[sqlite::queries]
/// # impl User { fn count() -> i64 { "SELECT count(*) FROM users" } }
/// #[sqlite::catalog(Task, User)]
/// struct Shop;
/// ```
#[proc_macro_attribute]
pub fn store(
    args: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    emit(database::catalog(backend::Dialect::Sqlite, args, input))
}

/// `redis::Shape`: a struct is its fields, however Redis lays them; `map` reads them by name, `lines` from INFO
///
/// ```
/// #[derive(redis::Shape)]
/// #[shape(map)]
/// struct Stream {
///     length: i64,
///     groups: Option<i64>,
/// }
/// ```
#[proc_macro_derive(Shape, attributes(shape))]
pub fn shape(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use crate::redis::shape::derive;
    use syn::DeriveInput;
    emit(derive(syn::parse_macro_input!(input as DeriveInput)))
}

#[doc(hidden)]
#[proc_macro]
pub fn commands(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use crate::redis::expand;
    syn::parse_macro_input!(input with expand).into()
}

#[doc(hidden)]
#[proc_macro]
pub fn batches(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use syn::parse::Nothing;
    syn::parse_macro_input!(input as Nothing);
    redis::batches().into()
}

#[doc(hidden)]
#[proc_macro]
pub fn builtin(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use crate::builtins::methods;
    emit(methods(syn::parse_macro_input!(input as backend::Dialect)))
}

#[doc(hidden)]
#[proc_macro]
pub fn each(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    use crate::each::Each;
    syn::parse_macro_input!(input as Each).emit().into()
}

#[doc(hidden)]
#[proc_macro]
pub fn rows(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    rows::tuples(syn::parse_macro_input!(input as backend::Dialect)).into()
}

fn emit(result: syn::Result<proc_macro2::TokenStream>) -> proc_macro::TokenStream {
    match result {
        Ok(tokens) => tokens.into(),
        Err(error) => error.into_compile_error().into(),
    }
}
