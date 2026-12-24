/// the statements of a program, which its start judges, and the schema that they need
pub trait Catalog: 'static {
    const LISTS: &'static [&'static [crate::Stmt]];
    const SCHEMA: Option<&'static crate::Schema> = None;
}
